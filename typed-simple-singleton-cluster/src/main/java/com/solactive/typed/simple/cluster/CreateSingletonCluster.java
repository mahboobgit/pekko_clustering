package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.Worker;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.cluster.typed.ClusterSingleton;
import org.apache.pekko.cluster.typed.ClusterSingletonSettings;
import org.apache.pekko.cluster.typed.SingletonActor;


public class CreateSingletonCluster
{
    static String SINGLETON_ACTOR_SYSTEM_NAME = "SimpleSingletonCluster";

    public static ActorRef startCluster(int port, String role)
    {

        StringBuilder customSettings = new StringBuilder();
        customSettings
                .append(String.format("pekko.remote.artery.canonical.port = %s\n", port))
                .append( String.format("pekko.cluster.roles = [\"%s\"]", role));

        Config config = ConfigFactory.parseString(customSettings.toString())
                .withFallback(ConfigFactory.load("singleton-cluster.conf"));


        ActorSystem system = ActorSystem.create(Worker.create(), SINGLETON_ACTOR_SYSTEM_NAME, config);

        ClusterSingleton singleton = ClusterSingleton.get(system);
        ClusterSingletonSettings settings = ClusterSingletonSettings.apply(system).withRole(role);
        return singleton.init(SingletonActor.of(Worker.create(), "WorkerSingleton").withSettings(settings));
    }
}
