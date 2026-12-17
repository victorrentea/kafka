package victor.training.amqp;

import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.qpid.protonj2.client.*;

import java.util.HashSet;
import java.util.Set;

import static java.util.concurrent.TimeUnit.SECONDS;

/// The 4 ways an AMQP 1.0 consumer can settle a message (the "outcomes"),
/// against an in-memory ActiveMQ Artemis broker. Just run main().
public class AmqpAcks {
  public static void main(String[] args) throws Exception {
    EmbeddedActiveMQ broker = new EmbeddedActiveMQ().setConfiguration(new ConfigurationImpl()
        .setPersistenceEnabled(false)
        .setSecurityEnabled(false)
        .addAcceptorConfiguration("amqp", "tcp://localhost:5672?protocols=AMQP")
        .addAddressSetting("#", new AddressSettings()
            .setDeadLetterAddress(SimpleString.of("DLQ")) // poison messages go here
            .setAutoCreateDeadLetterResources(true)
            .setDefaultAddressRoutingType(RoutingType.ANYCAST) // a queue, not a topic
            .setMaxDeliveryAttempts(3)));
    broker.start();

    try (Connection connection = Client.create().connect("localhost", 5672)) {
      try (Sender sender = connection.openSender("orders")) {
        for (String body : new String[]{"accept", "reject", "release", "modify"}) {
          sender.send(Message.create(body)).awaitSettlement();
        }
      }

      Receiver receiver = connection.openReceiver("orders", new ReceiverOptions().autoAccept(false));
      Set<String> seen = new HashSet<>();
      Delivery delivery;
      while ((delivery = receiver.receive(1, SECONDS)) != null) {
        String body = (String) delivery.message().body();
        long deliveryCount = delivery.message().deliveryCount(); // redeliveries so far
        System.out.printf("Got %-7s (deliveryCount=%d) ⇒ ", body, deliveryCount);
        if (!seen.add(body)) {
          System.out.println("✅ accept: 2nd time lucky");
          delivery.accept();
          continue;
        }
        switch (body) {
          case "accept" -> {
            System.out.println("✅ ACCEPTED: done, the broker deletes it");
            delivery.accept();
          }
          case "reject" -> {
            System.out.println("☠️ REJECTED: poison, never retry ⇒ dead-letter queue");
            delivery.reject("bad-format", "cannot parse");
          }
          case "release" -> {
            System.out.println("↩️ RELEASED: 'not me, not now', give it to someone else; deliveryCount NOT bumped");
            delivery.release();
          }
          case "modify" -> {
            System.out.println("🔁 MODIFIED(deliveryFailed): I tried and failed ⇒ retry; deliveryCount++ (counts towards max-delivery-attempts)");
            delivery.modified(true, false); // (deliveryFailed, undeliverableHere=don't send it back to me)
          }
        }
      }
      receiver.close();

      try (Receiver dlq = connection.openReceiver("DLQ::DLQ.orders") /* address::queue, auto-created per original address */) {
        Delivery dead;
        while ((dead = dlq.receive(1, SECONDS)) != null) {
          System.out.println("In DLQ: " + dead.message().body());
        }
      }
    } finally {
      broker.stop();
    }
  }
}
