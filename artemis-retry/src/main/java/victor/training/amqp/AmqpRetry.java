package victor.training.amqp;

import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.qpid.protonj2.client.*;

/// 3 ways to NACK a message on an in-memory ActiveMQ Artemis broker. Just run main().
public class AmqpRetry {
  public static void main(String[] args) throws Exception {
    EmbeddedActiveMQ broker = new EmbeddedActiveMQ().setConfiguration(new ConfigurationImpl()
        .setPersistenceEnabled(false)
        .setSecurityEnabled(false)
        .addAcceptorConfiguration("amqp", "tcp://localhost:5673?protocols=AMQP")
        .addAddressSetting("#", new AddressSettings()
            .setDeadLetterAddress(SimpleString.of("DLQ"))
            .setAutoCreateDeadLetterResources(true)
            .setDefaultAddressRoutingType(RoutingType.ANYCAST)
            .setMaxDeliveryAttempts(3)) // then ⇒ DLQ
        .addAddressSetting("delayed", new AddressSettings().setRedeliveryDelay(2000)));
    broker.start();

    try (Connection connection = Client.create().connect("localhost", 5673)) {
      for (String queue : new String[]{"fatal", "transient", "delayed"}) {
        connection.openSender(queue).send(Message.create(queue)).awaitSettlement();
      }
      ReceiverOptions manualAck = new ReceiverOptions().autoAccept(false);

      // 1. FATAL error ⇒ reject ⇒ straight to the DLQ, no retry
      Delivery d = log(connection.openReceiver("fatal", manualAck).receive());
      d.reject("fatal", "cannot parse");
      log(connection.openReceiver("DLQ::DLQ.fatal").receive()).accept();

      // 2. TRANSIENT error ⇒ modified(failed) ⇒ redelivered at once; 3rd attempt works
      Receiver transientQ = connection.openReceiver("transient", manualAck);
      while ((d = log(transientQ.receive())).message().deliveryCount() < 2) d.modified(true, false);
      d.accept();

      // 3. Same NACK, but the queue has redelivery-delay=2s ⇒ back no sooner than 2s later
      Receiver delayedQ = connection.openReceiver("delayed", manualAck);
      while ((d = log(delayedQ.receive())).message().deliveryCount() < 2) d.modified(true, false);
      d.accept();
    } finally {
      broker.stop();
    }
  }

  static long last = System.currentTimeMillis();

  static Delivery log(Delivery d) throws Exception {
    long now = System.currentTimeMillis();
    System.out.printf("+%4d ms  %-15s deliveryCount=%d%n", now - last, d.receiver().address(), d.message().deliveryCount());
    last = now;
    return d;
  }
}
