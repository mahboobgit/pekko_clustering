package com.solactive.simple.cluster;

import com.solactive.simple.cluster.actor.SingletonClusteringActor;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.ActorRef;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.actor.PoisonPill;
import org.apache.pekko.actor.Props;
import org.apache.pekko.cluster.singleton.ClusterSingletonManager;
import org.apache.pekko.cluster.singleton.ClusterSingletonManagerSettings;

public class CreateSingletonClusterNode
{
    static String SINGLETON_ACTOR_SYSTEM_NAME = "SimpleSingletonCluster";

    static ActorRef createSingletonActorSystem(int port, String role, String configSection)
    {
        StringBuilder customSettings = new StringBuilder();
        customSettings
                .append(String.format("pekko.remote.artery.canonical.port = %s\n", port));
                //.append( String.format("pekko.cluster.roles = [\"%s\"]", role));

        Config config = ConfigFactory.parseString(customSettings.toString())
                .withFallback(ConfigFactory.load("singleton-cluster.conf").getConfig(configSection));


        ActorSystem system = ActorSystem.create(SINGLETON_ACTOR_SYSTEM_NAME, config);
        system.actorOf(Props.create(SingletonClusteringActor.class, port, role, config));
        return system.actorOf(
                ClusterSingletonManager.props(
                        Props.create(SingletonClusteringActor.class),
                        PoisonPill.getInstance(),
                        ClusterSingletonManagerSettings.create(system).withRole(role)
                ),
                "index-aggregator"
        );

    }
}
