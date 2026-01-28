package com.solactive.typed.simple.cluster.cluster;

import com.solactive.typed.simple.cluster.actor.Worker;
import com.solactive.typed.simple.cluster.actor.model.Command;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.Props;
import org.apache.pekko.actor.typed.scaladsl.Behaviors;
import org.apache.pekko.cluster.Member;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.ClusterSingleton;
import org.apache.pekko.cluster.typed.ClusterSingletonSettings;
import org.apache.pekko.cluster.typed.SingletonActor;
import org.apache.pekko.management.javadsl.PekkoManagement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CreateSingletonCluster
{
    static String SINGLETON_ACTOR_SYSTEM_NAME = "SimpleSingletonCluster";
    private static final Logger logger = LoggerFactory.getLogger(CreateSingletonCluster.class);

    public static synchronized ActorRef<Command> startCluster(int port)
    {

        int managementPort = port + 1000;
        StringBuilder customSettings = new StringBuilder(String.format("pekko.remote.artery.canonical.port = %s", port))
                .append(String.format("\npekko.management.http.port = %s", managementPort));

        Config config = ConfigFactory
                .parseString(customSettings.toString())
                .withFallback(ConfigFactory.load("singleton-cluster.conf"));

        ActorSystem<?> system = ActorSystem.create(Behaviors.empty(), SINGLETON_ACTOR_SYSTEM_NAME, config);
        //Setting up cluster listener
        system.systemActorOf(SimpleClusterListener.create(), "listener", Props.empty());

        ClusterSingletonSettings settings = ClusterSingletonSettings
                .create(system);

        ClusterSingleton singleton = ClusterSingleton.get(system);
        ActorRef<Command> worker = singleton.init(SingletonActor.of(Worker.create(), "WorkerSingleton").withSettings(settings));
        waitForNodeToJoinCluster(system, Cluster.get(system));

        PekkoManagement.get(system).start().thenAccept(uri -> System.out.println (String.format("Pekko HTTP management endpoint running on port %s started." + uri)));
        HttpServer.start(system, 7000);

        return worker;
    }

    public static synchronized ActorRef<Command> startCluster(int port, String role)
    {
        int managementPort = port + 1000;
        StringBuilder customSettings = new StringBuilder(String.format("pekko.remote.artery.canonical.port = %s", port))
              .append(String.format("%npekko.management.http.port = %s", managementPort));
              //.append(String.format("%npekko.cluster.management.cluster.http.enabled = true"));

        if (role != null)
        {
            customSettings = customSettings
                  .append(String.format("\npekko.cluster.roles = [\"%s\"]", role));
        }

        Config config = ConfigFactory
                .parseString(customSettings.toString())
                .withFallback(ConfigFactory.load("singleton-cluster.conf"));

        ActorSystem<?> system = ActorSystem.create(Behaviors.empty(), SINGLETON_ACTOR_SYSTEM_NAME, config);

        PekkoManagement.get(system).start().thenAccept(uri -> logger.info(String.format("Pekko HTTP management endpoint running on: %s." + uri)));;
        HttpServer.start(system, 7000);

        //Setting up cluster listener
        system.systemActorOf(SimpleClusterListener.create(), "listener", Props.empty());

        ClusterSingletonSettings settings = ClusterSingletonSettings
                .create(system);

        if(role != null)
                settings = settings.withRole(role);

        ClusterSingleton singleton = ClusterSingleton.get(system);
        ActorRef<Command> worker = singleton.init(SingletonActor.of(Worker.create(), "WorkerSingleton").withSettings(settings));
        waitForNodeToJoinCluster(system, Cluster.get(system));
        return worker;
    }


    public static synchronized void clusterMonitor(int port)
    {
        String customSettings = String.format("pekko.remote.artery.canonical.port = %s\n", port);

        Config config = ConfigFactory
                .parseString(customSettings)
                .withFallback(ConfigFactory.load("singleton-cluster.conf"));

        ActorSystem.create(ClusterListenerActor.create(), SINGLETON_ACTOR_SYSTEM_NAME, config);
    }

    private static boolean delayLogMessage(long startTime, long endTime, long msDelayInLogging)
    {
        return startTime - endTime > msDelayInLogging;
    }

    private static synchronized void waitForNodeToJoinCluster(ActorSystem<?> system, Cluster cluster)
    {

        long startMonitoring = System.currentTimeMillis();

        Member selfMember;

        while (true)
        {
            selfMember = cluster.selfMember();
            if (selfMember.status() == MemberStatus.up() && !Thread.currentThread().isInterrupted())
            {
                logger.info(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>  Cluster node is up: {}", selfMember);
                break;
            }

            long timeElapsed = System.currentTimeMillis() - startMonitoring;
            if(timeElapsed >= 60000)
            {
                logger.warn("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@   Cluster node has not joined cluster since {} min. Continues to try joining. {}", String.format("%.3f", (double)timeElapsed / 60000), selfMember);
            }
            else
            {
                logger.info("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@   Cluster node is NOT up: {}", selfMember);
            }

            try
            {
                Thread.sleep(1000);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                return;
            }
        }
        logger.info("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@>  Cluster node is UP: {}", selfMember);
    }

}
