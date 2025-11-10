package org.expubsub.subscriber;

import org.expubsub.entity.Message;

public abstract class Subscriber {
    private final String id;

    public Subscriber(String id) {
        this.id = id;
    }

    public String getId() {
        return id;
    }

    public abstract void onMessage(Message message);
}
