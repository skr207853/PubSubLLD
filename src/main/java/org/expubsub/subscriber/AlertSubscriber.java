package org.expubsub.subscriber;

import org.expubsub.entity.Message;

public class AlertSubscriber extends Subscriber{
    public AlertSubscriber(String id) {
        super(id);
    }

    @Override
    public void onMessage(Message message) {
        System.out.println("!!! AlertSubscriber " + getId() + " received message: " + message.getPayload());
    }
}
