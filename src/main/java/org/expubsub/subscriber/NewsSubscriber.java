package org.expubsub.subscriber;

import org.expubsub.entity.Message;

public class NewsSubscriber extends Subscriber {
    public NewsSubscriber(String id) {
        super(id);
    }

    @Override
    public void onMessage(Message message) {
        System.out.println("NewsSubscriber " + getId() + " received message: " + message.getPayload());
    }
}
