package victor.training.artemis;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jms.annotation.EnableJms;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.jms.core.JmsTemplate;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

/// One app instance, consuming a queue with 2 threads, yet the credits of each SIM are processed in order:
/// JMSXGroupID=sim-N makes Artemis deliver all messages of one SIM to the same consumer (thread), one after the other.
/// The same messages sent without a group id get processed out of order. Just run main().
@EnableJms
@SpringBootApplication
public class MessageGroups {
  static final int SIMS = 3, CREDITS_PER_SIM = 5;
  static final CountDownLatch done = new CountDownLatch(2 * SIMS * CREDITS_PER_SIM);
  static final Random random = new Random();

  public static void main(String[] args) throws Exception {
    System.setProperty("spring.devtools.restart.enabled", "false"); // devtools (from the parent pom) would restart main ⇒ exit code 1
    var spring = SpringApplication.run(MessageGroups.class, args);
    done.await();
    System.out.println("\nwith JMSXGroupID: " + (grouped.outOfOrder == 0 ? "✅ every SIM in order" : "❌ " + grouped.outOfOrder + " out of order"));
    System.out.println("without:          " + (ungrouped.outOfOrder == 0 ? "✅ in order this time, by luck: run again" : "❌ " + ungrouped.outOfOrder + " out of order"));
    spring.close();
  }

  private final JmsTemplate jms;

  MessageGroups(JmsTemplate jms) {
    this.jms = jms;
  }

  @EventListener(ApplicationReadyEvent.class)
  public void send() {
    for (int credit = 1; credit <= CREDITS_PER_SIM; credit++) {
      for (int sim = 1; sim <= SIMS; sim++) {
        String body = "sim-" + sim + " credit#" + credit;
        String group = "sim-" + sim;
        jms.convertAndSend("credits.grouped", body, m -> {
          m.setStringProperty("JMSXGroupID", group); // ⭐️ all messages of a SIM go to the same consumer
          return m;
        });
        jms.convertAndSend("credits.ungrouped", body);
      }
    }
  }

  @JmsListener(id = "grouped", destination = "credits.grouped", concurrency = "2")
  public void grouped(String body) throws Exception {
    grouped.process(body);
  }

  @JmsListener(id = "ungrouped", destination = "credits.ungrouped", concurrency = "2")
  public void ungrouped(String body) throws Exception {
    ungrouped.process(body);
  }

  static final Checker grouped = new Checker(), ungrouped = new Checker();

  /// remembers the last credit# processed for each SIM, complains when an older one comes after it
  static class Checker {
    final Map<String, Integer> lastCredit = new ConcurrentHashMap<>();
    volatile int outOfOrder;

    void process(String body) throws InterruptedException {
      String sim = body.split(" ")[0];
      int credit = Integer.parseInt(body.split("#")[1]);
      Thread.sleep(random.nextInt(50)); // the work takes a variable time
      int last = lastCredit.merge(sim, credit, Math::max);
      boolean late = last > credit;
      if (late) outOfOrder++;
      System.out.printf("%-12s %-18s %s%n", Thread.currentThread().getName(), body, late ? "❌ after credit#" + last : "");
      done.countDown();
    }
  }
}
