package org.expubsub.service;

import org.expubsub.entity.Message;
import org.expubsub.entity.Topic;
import org.expubsub.subscriber.Subscriber;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class PubSubService {
    private static final PubSubService INSTANCE = new PubSubService();
    private final Map<String, Topic> topicRegistry;
    private final ExecutorService deliveryExecutor;

    private PubSubService() {
        this.topicRegistry = new ConcurrentHashMap<>();
        this.deliveryExecutor = Executors.newCachedThreadPool();
    }

    public static PubSubService getInstance() {
        return INSTANCE;
    }

    public void createTopic(String topicName) {
        topicRegistry.putIfAbsent(topicName, new Topic(topicName, deliveryExecutor));
        System.out.println("Topic " + topicName + " created");
    }

    public void subscribe(String topicName, Subscriber subscriber) {
        Topic topic = topicRegistry.get(topicName);
        if (topic == null) {
            throw new IllegalArgumentException("Topic " + topicName + " does not exist");
        }
        topic.addSubscriber(subscriber);
        System.out.println("Subscriber " + subscriber.getId() + " subscribed to topic " + topicName);
    }

    public void unsubscribe(String topicName, Subscriber subscriber) {
        Topic topic = topicRegistry.get(topicName);
        if (topic == null) {
            throw new IllegalArgumentException("Topic " + topicName + " does not exist");
        }
        topic.removeSubscriber(subscriber);
        System.out.println("Subscriber " + subscriber.getId() + " unsubscribed from topic " + topicName);
    }

    public void publish(String topicName, Message message) {
        Topic topic = topicRegistry.get(topicName);
        if (topic == null) {
            throw new IllegalArgumentException("Topic " + topicName + " does not exist");
        }
        System.out.println("Message " + message.getPayload() + " published to topic " + topicName);
        topic.broadcast(message);
    }

    public void shutdown() {
        System.out.println("Shutting down PubSubService......");
        deliveryExecutor.shutdown();
        try {
            if (!deliveryExecutor.awaitTermination(20, TimeUnit.SECONDS)) {
                deliveryExecutor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            System.err.println(ex.getMessage());
        } finally {
            deliveryExecutor.shutdownNow();
        }
        System.out.println("PubSubService shutdown completed");
    }

}
