package victor.training.amqp;

import org.apache.qpid.protonj2.client.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.LocalTime;
import java.util.Base64;
import java.util.Random;

/// Keeps realistic traffic flowing through the Artemis in Docker, so the web console (http://localhost:8161)
/// has something to argue about. Start the broker first:
///   docker run -d --name artemis-gui -p 61616:61616 -p 8161:8161 --rm apache/artemis:latest-alpine
/// Runs until you stop it. Each queue tells one war story:
/// It first configures the broker through the console's Jolokia endpoint (artemis/artemis), then:
/// - orders            a fast and a slow consumer, each prefetching 200 ⇒ the slow one hoards messages
/// - payments          1 in 5 is a poison pill ⇒ 3 attempts in milliseconds ⇒ DLQ
/// - shipments         message groups ⇒ every order sticks to one consumer
/// - notifications     multicast: email + sms consume, the subscription of the decommissioned legacy-crm keeps growing
/// - quotes            10s TTL, nobody listens ⇒ they end up in ExpiryQueue
/// - reminders         scheduled delivery, minutes ahead ⇒ the broker as a scheduler
/// - prices            last-value queue on 'symbol' ⇒ only the latest price per symbol survives
/// - audit             nobody consumes, max 20 messages in memory ⇒ the address pages to disk
/// - orders.import     max 30 messages, BLOCK policy ⇒ the producer gets stuck; a slow consumer lets it trickle
public class ArtemisTraffic {
  static final Random random = new Random();

  public static void main(String[] args) throws Exception {
    // broker config, done through the web console's JMX-over-HTTP (Jolokia), as you could do by hand in the console
    addressSettings("payments", "{'maxDeliveryAttempts':3,'redeliveryDelay':0,'deadLetterAddress':'DLQ','autoCreateDeadLetterResources':true}");
    addressSettings("prices", "{'defaultLastValueKey':'symbol'}");
    addressSettings("audit", "{'maxSizeMessages':20,'addressFullMessagePolicy':'PAGE'}");
    addressSettings("orders.import", "{'maxSizeMessages':30,'addressFullMessagePolicy':'BLOCK'}");
    for (String subscriber : new String[]{"email", "sms", "legacy-crm"})
      jolokia("createQueue(java.lang.String,boolean)", "{'name':'notifications." + subscriber
          + "','address':'notifications','routing-type':'MULTICAST','durable':true,'auto-create-address':true}", true);

    run("orders producer", c -> {
      Sender s = queueSender(c, "orders");
      for (int i = 1; ; i++, sleep(200)) s.send(Message.create("{orderId:" + i + "}"));
    });
    consume("orders", "fast-consumer", 200, 50);
    consume("orders", "slow-consumer", 200, 3000);

    run("payments producer", c -> {
      Sender s = queueSender(c, "payments");
      for (int i = 1; ; i++, sleep(1000)) s.send(Message.create(i % 5 == 0 ? "{amount:-1}" : "{amount:" + i * 10 + "}"));
    });
    run("payments consumer", c -> {
      Receiver r = queueReceiver(c, "payments", new ReceiverOptions().autoAccept(false));
      while (true) {
        Delivery d = r.receive();
        if (d.message().body().toString().contains("-1")) d.modified(true, false); // NACK ⇒ retried at once
        else d.accept();
      }
    });

    run("shipments producer", c -> {
      Sender s = queueSender(c, "shipments");
      for (int i = 1; ; i++, sleep(500)) {
        String order = "order-" + (1 + random.nextInt(4));
        s.send(Message.create("{step:" + i + "}").groupId(order));
      }
    });
    for (String name : new String[]{"shipper-A", "shipper-B"}) {
      run(name, c -> {
        Receiver r = queueReceiver(c, "shipments", new ReceiverOptions());
        while (true) {
          Delivery d = r.receive();
          log(name + " got " + d.message().groupId());
          sleep(300);
        }
      });
    }

    run("notifications publisher", c -> {
      SenderOptions topic = new SenderOptions();
      topic.targetOptions().capabilities("topic"); // multicast: every subscription gets a copy
      Sender s = c.openSender("notifications", topic);
      for (int i = 1; ; i++, sleep(1000)) s.send(Message.create("{event:CustomerRegistered, id:" + i + "}"));
    });
    consume("notifications::notifications.email", "email", 10, 0);
    consume("notifications::notifications.sms", "sms", 10, 0);

    run("quotes producer", c -> {
      Sender s = queueSender(c, "quotes");
      for (int i = 1; ; i++, sleep(2000)) s.send(Message.create("{quote:" + i + "}").timeToLive(10_000));
    });

    run("reminders producer", c -> {
      Sender s = queueSender(c, "reminders");
      for (int i = 1; ; i++, sleep(5000)) {
        long at = System.currentTimeMillis() + (1 + random.nextInt(10)) * 60_000L;
        s.send(Message.create("{remind:" + i + "}").annotation("x-opt-delivery-time", at));
      }
    });

    run("prices producer", c -> {
      Sender s = queueSender(c, "prices");
      String[] symbols = {"EUR/USD", "BTC", "AAPL"};
      for (int i = 1; ; i++, sleep(300)) {
        String symbol = symbols[random.nextInt(symbols.length)];
        s.send(Message.create("{" + symbol + ":" + (100 + random.nextInt(50)) + "}").property("symbol", symbol));
      }
    });

    run("audit producer", c -> {
      Sender s = queueSender(c, "audit");
      for (int i = 1; ; i++, sleep(100)) s.send(Message.create("{audit:" + i + "}"));
    });

    run("orders.import producer", c -> {
      Sender s = queueSender(c, "orders.import");
      for (int i = 1; ; i++) {
        long t0 = System.currentTimeMillis();
        s.send(Message.create("{import:" + i + "}"));
        long waited = System.currentTimeMillis() - t0;
        if (waited > 500) log("orders.import producer was BLOCKED " + waited + " ms");
      }
    });
    consume("orders.import", "import-consumer", 1, 3000);

    Thread.currentThread().join();
  }

  static void consume(String address, String name, int prefetch, long millisPerMessage) {
    run(name, c -> {
      Receiver r = queueReceiver(c, address, new ReceiverOptions().creditWindow(prefetch));
      while (true) {
        r.receive();
        sleep(millisPerMessage);
      }
    });
  }

  // "queue" capability ⇒ Artemis auto-creates an ANYCAST queue (without it: a MULTICAST subscription per receiver)
  static Sender queueSender(Connection c, String address) throws Exception {
    SenderOptions options = new SenderOptions();
    options.targetOptions().capabilities("queue");
    return c.openSender(address, options);
  }

  static Receiver queueReceiver(Connection c, String address, ReceiverOptions options) throws Exception {
    if (!address.contains("::")) options.sourceOptions().capabilities("queue");
    return c.openReceiver(address, options);
  }

  static void addressSettings(String match, String json) throws Exception {
    jolokia("addAddressSettings(java.lang.String,java.lang.String)", match, json);
  }

  static void jolokia(String operation, Object... arguments) throws Exception {
    StringBuilder args = new StringBuilder();
    for (Object a : arguments) args.append(args.isEmpty() ? "" : ",")
        .append(a instanceof String str ? '"' + str.replace("'", "\\\"") + '"' : a);
    String body = "{\"type\":\"exec\",\"mbean\":\"org.apache.activemq.artemis:broker=\\\"0.0.0.0\\\"\","
                  + "\"operation\":\"" + operation + "\",\"arguments\":[" + args + "]}";
    HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create("http://localhost:8161/console/jolokia/"))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString("artemis:artemis".getBytes()))
        .header("Origin", "http://localhost")
        .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    if (!response.body().contains("\"status\":200")) log(operation + " ⇒ " + response.body().substring(0, Math.min(200, response.body().length())));
  }

  interface Work { void run(Connection c) throws Exception; }

  static void run(String name, Work work) {
    Thread.ofVirtual().name(name).start(() -> {
      try (Connection c = Client.create().connect("localhost", 61616,
          new ConnectionOptions().user("artemis").password("artemis"))) {
        work.run(c);
      } catch (Exception e) {
        log(name + " died: " + e);
      }
    });
  }

  static void sleep(long millis) throws InterruptedException {
    if (millis > 0) Thread.sleep(millis);
  }

  static void log(String s) {
    System.out.println(LocalTime.now().withNano(0) + " " + s);
  }
}
