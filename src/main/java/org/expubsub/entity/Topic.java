package org.expubsub.entity;

import org.expubsub.subscriber.Subscriber;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ExecutorService;

public class Topic {
    private final String name;
    private final Set<Subscriber> subscribers;
    private final ExecutorService deliveryService;

    public Topic(String name, ExecutorService deliveryService) {
        this.name = name;
        this.subscribers = new CopyOnWriteArraySet<>();
        this.deliveryService = deliveryService;
    }

    public String getName() {
        return name;
    }

    public void addSubscriber(Subscriber subscriber) {
        subscribers.add(subscriber);
    }

    public void removeSubscriber(Subscriber subscriber) {
        subscribers.remove(subscriber);
    }

    public void broadcast(Message message) {
        subscribers.forEach(
                subscriber -> deliveryService.submit(() -> {
                    try {
                        subscriber.onMessage(message);
                    } catch (Exception e) {
                        System.err.println("Error delivering message to subscriber "+subscriber.getId()+": "+e.getMessage());
                    }
                }));
    }

}











