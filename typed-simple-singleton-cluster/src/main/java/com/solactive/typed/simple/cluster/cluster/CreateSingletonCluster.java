package com.solactive.typed.simple.cluster.cluster;

import com.solactive.typed.simple.cluster.actor.Worker;
import com.solactive.typed.simple.cluster.actor.model.Command;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.cluster.ClusterEvent;
import org.apache.pekko.cluster.Member;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.ClusterSingleton;
import org.apache.pekko.cluster.typed.ClusterSingletonSettings;
import org.apache.pekko.cluster.typed.SingletonActor;
import java.time.Duration;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class CreateSingletonCluster
{
    static String SINGLETON_ACTOR_SYSTEM_NAME = "SimpleSingletonCluster";


    public static synchronized ActorRef<Command> startCluster(int port, String role)
    {
        StringBuilder customSettings = new StringBuilder(String.format("pekko.remote.artery.canonical.port = %s\n", port))
                .append(String.format("pekko.cluster.roles = [\"%s\"]", role));

        Config config = ConfigFactory
                .parseString(customSettings.toString())
                .withFallback(ConfigFactory.load("singleton-cluster.conf"));

        ActorSystem<Command> system = ActorSystem.create(Worker.create(), SINGLETON_ACTOR_SYSTEM_NAME, config);

        ClusterSingletonSettings settings = ClusterSingletonSettings
                .create(system)
                .withRole(role)
                .withNoDataCenter();

        ClusterSingleton singleton = ClusterSingleton.get(system);
        ActorRef<Command> worker = singleton.init(SingletonActor.of(Worker.create(), "WorkerSingleton").withSettings(settings));
        waitForClusterToJoin(system, Cluster.get(system));
        return worker;
    }


    public static synchronized void clusterMonitor(int port)
    {
        StringBuilder customSettings = new StringBuilder(String.format("pekko.remote.artery.canonical.port = %s\n", port));

        Config config = ConfigFactory
                .parseString(customSettings.toString())
                .withFallback(ConfigFactory.load("singleton-cluster.conf"));

        ActorSystem.create(ClusterListenerActor.create(), SINGLETON_ACTOR_SYSTEM_NAME, config);
    }

    private static synchronized void waitForClusterToJoin(ActorSystem<Command> system, Cluster cluster)
    {
        while (true)
        {
            Member selfMember = cluster.selfMember();
            if (selfMember.status() == MemberStatus.up())
            {
                system.log().info(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>  Cluster node is up: {}", selfMember);
                break;
            }
            try
            {
                system.log().info("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@   Cluster node is not up: {}", selfMember);
                Thread.sleep(1000);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }
    }

}
