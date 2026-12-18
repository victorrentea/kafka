package victor.training.artemis;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.MessageListener;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.listener.DefaultMessageListenerContainer;

import java.util.concurrent.atomic.AtomicInteger;

/// Spring's DefaultMessageListenerContainer, left with its defaults (AUTO_ACKNOWLEDGE, not transacted),
/// acks the message BEFORE calling your listener ⇒ a crash in the listener loses the message. Just run main().
/// Spring Boot's auto-configured @JmsListener factory is transacted (safe), but a hand-made
/// `new DefaultJmsListenerContainerFactory()` is back to AUTO_ACKNOWLEDGE.
public class AutoAckLoss {
  static EmbeddedActiveMQ broker;

  public static void main(String[] args) throws Exception {
    broker = new EmbeddedActiveMQ().setConfiguration(new ConfigurationImpl()
        .setPersistenceEnabled(false)
        .setSecurityEnabled(false)
        .addAcceptorConfiguration("in-vm", "vm://0"));
    broker.start();
    ConnectionFactory connectionFactory = new ActiveMQConnectionFactory("vm://0");
    new JmsTemplate(connectionFactory).convertAndSend("auto", "M1");
    new JmsTemplate(connectionFactory).convertAndSend("transacted", "M1");

    System.out.println("1) DefaultMessageListenerContainer with its defaults (AUTO_ACKNOWLEDGE):");
    consume(connectionFactory, "auto", false);
    System.out.println("\n2) the same with sessionTransacted=true (as Spring Boot's listener factory does):");
    consume(connectionFactory, "transacted", true);
    broker.stop();
  }

  static void consume(ConnectionFactory connectionFactory, String queue, boolean transacted) throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    var container = new DefaultMessageListenerContainer();
    container.setConnectionFactory(connectionFactory);
    container.setDestinationName(queue);
    container.setSessionTransacted(transacted);
    container.setMessageListener((MessageListener) message -> {
      int attempt = attempts.incrementAndGet();
      System.out.println("   attempt " + attempt + " entered the listener; messages on the broker: " + messagesOnBroker(queue));
      if (attempt == 1) throw new RuntimeException("💥 crash in the listener");
      System.out.println("   ✅ processed");
    });
    container.setErrorHandler(e -> System.out.println("   " + e.getMessage()));
    container.afterPropertiesSet();
    container.start();
    Thread.sleep(2000);
    container.shutdown();
    long left = messagesOnBroker(queue);
    System.out.println("   ⇒ " + attempts + " attempt(s), messages left on the broker: " + left
                       + (attempts.get() == 1 && left == 0 ? "  ❌ M1 is LOST (not even in a DLQ): only your logs know it existed" : ""));
  }

  static long messagesOnBroker(String queue) {
    return broker.getActiveMQServer().locateQueue(queue).getMessageCount(); // includes delivered-but-not-acked
  }
}
