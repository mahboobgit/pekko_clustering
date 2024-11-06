package com.solactive.typed.simple.cluster.cluster;

import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.PostStop;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.apache.pekko.cluster.ClusterEvent;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.Subscribe;
import org.apache.pekko.cluster.typed.Unsubscribe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SimpleClusterListener extends AbstractBehavior<ClusterEvent.ClusterDomainEvent>
{
   private final Cluster cluster;
   private static final Logger logger = LoggerFactory.getLogger(SimpleClusterListener.class);

   public SimpleClusterListener(ActorContext<ClusterEvent.ClusterDomainEvent> context)
   {
      super(context);
      this.cluster = Cluster.get(context.getSystem());
      // subscribe to cluster changes
      cluster.subscriptions()
            .tell(Subscribe.create(getContext().getSelf(), ClusterEvent.ClusterDomainEvent.class));

   }

   public static Behavior<ClusterEvent.ClusterDomainEvent> create()
   {
      return Behaviors.setup(SimpleClusterListener::new);
   }


   // Method to handle PostStop lifecycle signal. re-subscribe when restart
   private Behavior<ClusterEvent.ClusterDomainEvent> onPostStop()
   {
      getContext().getLog().info("postStop()");
      cluster.subscriptions().tell(new Unsubscribe<>(getContext().getSelf()) );
      return Behaviors.same();
   }

   @Override
   public Receive<ClusterEvent.ClusterDomainEvent> createReceive()
   {
      return newReceiveBuilder()
            .onMessage(ClusterEvent.MemberUp.class, up -> {logger.info("Member is up: {}", up.member()); return Behaviors.same(); })
            .onMessage(ClusterEvent.RoleLeaderChanged.class, roleLeader -> {logger.info("Role leader changed: {}", roleLeader); return Behaviors.same();})
            .onMessage(ClusterEvent.MemberEvent.class, allEvents -> {logger.debug("Cluster event: {}", allEvents); return Behaviors.same();})
            .onSignal(PostStop.class, signal -> onPostStop())  // Handle PostStop signal
            .onAnyMessage(this::onUnhandledMessage)
            .build();
   }

   private Behavior<ClusterEvent.ClusterDomainEvent> onUnhandledMessage(ClusterEvent.ClusterDomainEvent message)
   {
      logger.debug("Unhandled message: {}", message);
      return Behaviors.same();
   }
}
