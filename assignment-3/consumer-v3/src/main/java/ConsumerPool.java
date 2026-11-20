import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;

import java.io.IOException;
import java.util.Map;

// the message consumers: one channel per resort queue, on the resort's broker. a resort's queue is consumed on one
// channel only, and the rabbit client hands a channel's messages to one thread at a time in order, so each resort is
// consumed in queue order (assignment 2). fixed at one per resort: assignment 2's dynamic scaling is gone, because a
// channel's acks now come from its resort's DB writer (up to the last swipe of a batch that is safe), and a rescale
// would close channels while their swipes are still waiting in a batch
public class ConsumerPool {
  private final SwipeConsumer[] consumers = new SwipeConsumer[Topology.NUM_RESORTS];

  // connections: one per broker (its consumer threads are its executor). writers: one per resort, writers[r-1]
  public void start(Map<String, Connection> connections, AggregatorPool aggregators, DbWriter[] writers)
      throws IOException {
    for (int resortID = 1; resortID <= Topology.NUM_RESORTS; resortID++) {
      Channel channel = connections.get(Config.brokerOf(resortID)).createChannel();
      channel.basicQos(Config.PREFETCH);
      consumers[resortID - 1] = new SwipeConsumer(channel, aggregators, writers[resortID - 1]);
      channel.basicConsume(Topology.queue(resortID), false, consumers[resortID - 1]);
    }
    System.out.println("[ConsumerPool] " + Topology.NUM_RESORTS + " resort channels on " + connections.size()
        + " broker(s), prefetch " + Config.PREFETCH);
  }

  // the writer of resort r acks through this
  public void ack(int resortID, long tag) {
    consumers[resortID - 1].ack(tag);
  }

  // stop taking messages; the ones already delivered are handed over before this returns
  public void stop() {
    for (SwipeConsumer consumer : consumers) {
      if (consumer != null) {
        consumer.cancelAndWait();
      }
    }
  }
}
