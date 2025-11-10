package org.expubsub.service;

import org.expubsub.entity.Message;
import org.expubsub.subscriber.Subscriber;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PubSubServiceIntegrationTest {
    private PubSubService pubSubService;
    private static final String TEST_TOPIC = "test-topic";
    private static final String TEST_MESSAGE = "Test message";
    private static final int TIMEOUT_SECONDS = 5;

    @BeforeEach
    void setUp() {
        pubSubService = PubSubService.getInstance();
        pubSubService.createTopic(TEST_TOPIC);
    }

    @AfterEach
    void tearDown() {
        pubSubService.shutdown();
    }

    @Test
    void testSubscribeAndPublish() throws InterruptedException {
        // Create test subscribers
        TestSubscriber subscriber1 = new TestSubscriber("subscriber-1");
        TestSubscriber subscriber2 = new TestSubscriber("subscriber-2");

        // Subscribe both subscribers to the topic
        pubSubService.subscribe(TEST_TOPIC, subscriber1);
        pubSubService.subscribe(TEST_TOPIC, subscriber2);

        // Publish a message
        Message testMessage = new Message(TEST_MESSAGE);
        pubSubService.publish(TEST_TOPIC, testMessage);

        // Wait for messages to be delivered
        boolean allMessagesReceived = 
            subscriber1.awaitMessage() && 
            subscriber2.awaitMessage();

        assertTrue(allMessagesReceived, "All subscribers should receive the message");
        assertEquals(TEST_MESSAGE, subscriber1.getLastMessage().getPayload());
        assertEquals(TEST_MESSAGE, subscriber2.getLastMessage().getPayload());
    }

    @Test
    void testUnsubscribe() throws InterruptedException {
        // Create test subscribers
        TestSubscriber subscriber1 = new TestSubscriber("subscriber-1");
        TestSubscriber subscriber2 = new TestSubscriber("subscriber-2");

        // Subscribe both subscribers
        pubSubService.subscribe(TEST_TOPIC, subscriber1);
        pubSubService.subscribe(TEST_TOPIC, subscriber2);

        // Unsubscribe one
        pubSubService.unsubscribe(TEST_TOPIC, subscriber1);

        // Publish a message
        Message testMessage = new Message(TEST_MESSAGE);
        pubSubService.publish(TEST_TOPIC, testMessage);

        // Only subscriber2 should receive the message
        assertFalse(subscriber1.awaitMessage(), "Unsubscribed subscriber should not receive messages");
        assertTrue(subscriber2.awaitMessage(), "Subscribed subscriber should receive messages");
        assertEquals(TEST_MESSAGE, subscriber2.getLastMessage().getPayload());
    }

    @Test
    void testMultipleMessages() throws InterruptedException {
        TestSubscriber subscriber = new TestSubscriber("subscriber-1");
        pubSubService.subscribe(TEST_TOPIC, subscriber);

        int messageCount = 5;
        for (int i = 0; i < messageCount; i++) {
            pubSubService.publish(TEST_TOPIC, new Message(TEST_MESSAGE + i));
        }

        // Wait for all messages to be delivered
        for (int i = 0; i < messageCount; i++) {
            assertTrue(subscriber.awaitMessage(), "Should receive message " + i);
            assertEquals(TEST_MESSAGE + i, subscriber.getReceivedMessages().get(i).getPayload());
        }
    }

    @Test
    void testConcurrentPublishes() throws InterruptedException {
        int subscriberCount = 3;
        int messagesPerPublisher = 10;
        List<TestSubscriber> subscribers = new ArrayList<>();
        
        // Create and subscribe all subscribers
        for (int i = 0; i < subscriberCount; i++) {
            TestSubscriber subscriber = new TestSubscriber("subscriber-" + i);
            subscribers.add(subscriber);
            pubSubService.subscribe(TEST_TOPIC, subscriber);
        }

        // Publish messages from multiple threads
        Thread[] publishers = new Thread[messagesPerPublisher];
        for (int i = 0; i < messagesPerPublisher; i++) {
            final int messageNum = i;
            publishers[i] = new Thread(() -> 
                pubSubService.publish(TEST_TOPIC, new Message(TEST_MESSAGE + messageNum))
            );
            publishers[i].start();
        }

        // Wait for all publishers to finish
        for (Thread publisher : publishers) {
            publisher.join();
        }

        // Verify all subscribers received all messages
        for (TestSubscriber subscriber : subscribers) {
            for (int i = 0; i < messagesPerPublisher; i++) {
                assertTrue(subscriber.awaitMessage(), 
                    "Subscriber " + subscriber.getId() + " should receive message " + i);
            }
            assertEquals(messagesPerPublisher, subscriber.getReceivedMessages().size());
        }
    }

    @Test
    void testNonExistentTopic() {
        TestSubscriber subscriber = new TestSubscriber("subscriber-1");
        
        assertThrows(IllegalArgumentException.class, 
            () -> pubSubService.publish("non-existent-topic", new Message("test")),
            "Publishing to non-existent topic should throw exception");
            
        assertThrows(IllegalArgumentException.class,
            () -> pubSubService.subscribe("non-existent-topic", subscriber),
            "Subscribing to non-existent topic should throw exception");
            
        assertThrows(IllegalArgumentException.class,
            () -> pubSubService.unsubscribe("non-existent-topic", subscriber),
            "Unsubscribing from non-existent topic should throw exception");
    }

    @Test
    void testMultipleTopics() throws InterruptedException {
        String topic1 = "topic-1";
        String topic2 = "topic-2";
        pubSubService.createTopic(topic1);
        pubSubService.createTopic(topic2);

        TestSubscriber subscriber1 = new TestSubscriber("sub-1");
        TestSubscriber subscriber2 = new TestSubscriber("sub-2");

        // Subscribe to different topics
        pubSubService.subscribe(topic1, subscriber1);
        pubSubService.subscribe(topic2, subscriber2);

        // Publish to topic1
        pubSubService.publish(topic1, new Message("message-1"));
        assertTrue(subscriber1.awaitMessage(), "Subscriber1 should receive message from topic1");
        assertFalse(subscriber2.awaitMessage(), "Subscriber2 should not receive message from topic1");

        // Publish to topic2
        pubSubService.publish(topic2, new Message("message-2"));
        assertTrue(subscriber2.awaitMessage(), "Subscriber2 should receive message from topic2");
        assertFalse(subscriber1.getReceivedMessages().stream().anyMatch(m -> m.getPayload().equals("message-2")), "Subscriber1 should not receive message from topic2");
    }

    // Helper class for testing subscribers
    private static class TestSubscriber extends Subscriber {
        private final List<Message> receivedMessages = new CopyOnWriteArrayList<>();
        private final AtomicInteger messageCount = new AtomicInteger(0);
        private final CountDownLatch messageLatch;
        private volatile Message lastMessage;

        public TestSubscriber(String id) {
            this(id, 1); // Default to expecting 1 message
        }

        public TestSubscriber(String id, int expectedMessageCount) {
            super(id);
            this.messageLatch = new CountDownLatch(expectedMessageCount);
        }

        @Override
        public void onMessage(Message message) {
            receivedMessages.add(message);
            lastMessage = message;
            messageCount.incrementAndGet();
            messageLatch.countDown();
        }

        public Message getLastMessage() {
            return lastMessage;
        }

        public int getMessageCount() {
            return messageCount.get();
        }

        public List<Message> getReceivedMessages() {
            return new ArrayList<>(receivedMessages);
        }

        public boolean awaitMessage() throws InterruptedException {
            return messageLatch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        public boolean awaitMessages(int expectedCount) throws InterruptedException {
            long startTime = System.currentTimeMillis();
            while (messageCount.get() < expectedCount && 
                   System.currentTimeMillis() - startTime < TIMEOUT_SECONDS * 1000L) {
                Thread.sleep(10);
            }
            return messageCount.get() >= expectedCount;
        }
    }
}
