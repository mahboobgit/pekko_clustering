package com.solactive.simple.cluster;

import org.apache.pekko.actor.ActorRef;

import static com.solactive.simple.cluster.CreateSingletonClusterNode.createSingletonActorSystem;

public class SingletonCluster_Node4
{
    public static void main(String[] args) throws InterruptedException
    {
        int port = 2554;
        String role = ROLES.Worker.toString();
        ActorRef actor = createSingletonActorSystem(port, role, "node4");

//        System.out.println("Sending 1st message :::::::::::::::");
//        actor.tell(String.format("1st message %s from %s", role, port), actor);

        Thread.sleep(50000);
        System.out.println("Sending 2nd message :::::::::::::::");
        actor.tell(String.format("%s from %s", role, port), actor);
    }
}
