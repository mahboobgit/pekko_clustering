package com.solactive.simple.cluster.actor;


import org.apache.pekko.actor.AbstractLoggingActor;
import org.apache.pekko.actor.Props;
import org.apache.pekko.cluster.Cluster;
import org.apache.pekko.cluster.ClusterEvent;
import org.apache.pekko.japi.pf.ReceiveBuilder;
import scala.PartialFunction;
import scala.runtime.BoxedUnit;

public class SingletonClusteringActor extends AbstractLoggingActor
{
    private final Cluster cluster = Cluster.get(getContext().system());
    private PartialFunction<Object, BoxedUnit> running;

    public SingletonClusteringActor()
    {
        System.out.println("SingletonClusteringActor constructor");
    }

    public static Props props()
    {
        System.out.println("SingletonClusteringActor props");
        return Props.create(SingletonClusteringActor.class);
    }

    @Override
    public Receive createReceive() {
        return ReceiveBuilder.create()
                .match(ClusterEvent.MemberUp.class, this::activate)
                .match(String.class, this::handleMessage)
                .matchAny(this::unhandledMessage)
                .build();
    }

    private void activate(ClusterEvent.MemberUp up)
    {
        log().debug("Member is up: {}", up.member());

        running = ReceiveBuilder.create()
                .match(String.class, this::handleMessage)
                .matchAny(this::unhandledMessage)
                .build()
                .onMessage();
        context().become(running);
    }


    @Override
    public void preStart()
    {
        cluster.subscribe(getSelf(), ClusterEvent.initialStateAsEvents(), ClusterEvent.MemberEvent.class, ClusterEvent.UnreachableMember.class);
    }

    @Override
    public void postStop()
    {
        cluster.unsubscribe(getSelf());
    }


    private void unhandledMessage(Object message)
    {
        log().warning("RECEIVED UNKNOWN MESSAGE: {}", message);
    }

    private void handleMessage(String msg)
    {
        log().info("RECEIVED {} FROM {}", msg, getSender().path());
    }
}
