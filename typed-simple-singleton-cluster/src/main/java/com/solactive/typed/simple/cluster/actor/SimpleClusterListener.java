package com.solactive.typed.simple.cluster.actor;

import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.apache.pekko.cluster.ClusterEvent;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;

public class SimpleClusterListener extends AbstractBehavior<ClusterEvent.ClusterDomainEvent>
{

    public SimpleClusterListener(ActorContext<ClusterEvent.ClusterDomainEvent> context)
    {
        super(context);
        getContext().getLog().info("############### SimpleClusterListener created ###############");
    }

    public static Behavior<ClusterEvent.ClusterDomainEvent> create()
    {
        return Behaviors.setup(SimpleClusterListener::new);
    }

    @Override
    public Receive<ClusterEvent.ClusterDomainEvent> createReceive() {
        return null;
    }
}
