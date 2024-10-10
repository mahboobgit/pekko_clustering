package com.solactive.cluster.singleton;


import com.solactive.cluster.singleton.actor.IndexAggregatorActor;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.ActorRef;
import org.apache.pekko.actor.PoisonPill;
import org.apache.pekko.actor.Props;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.cluster.singleton.ClusterSingletonManager;
import org.apache.pekko.cluster.singleton.ClusterSingletonManagerSettings;

public class SingletonMasterApp
{
    static String SINGLETON_ACTOR_SYSTEM_NAME = "SingletonCluster";


    static ActorRef createSingletonActorSystem(int port, String role)
    {
        String portSetting = String.format("pekko.remote.artery.canonical.port = %s", port);
        Config config = ConfigFactory.parseString(portSetting)
                .withFallback(ConfigFactory.load("pekko.conf"));

        ActorSystem system = ActorSystem.create(SINGLETON_ACTOR_SYSTEM_NAME, config);

        return system.actorOf(
                ClusterSingletonManager.props(
                        Props.create(IndexAggregatorActor.class),
                        PoisonPill.getInstance(),
                        ClusterSingletonManagerSettings.create(system).withRole(role)
                ),
                "index-aggregator"
        );

    }

}
