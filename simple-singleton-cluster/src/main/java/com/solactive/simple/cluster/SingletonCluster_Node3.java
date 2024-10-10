package com.solactive.simple.cluster;

import org.apache.pekko.actor.ActorRef;

import static com.solactive.simple.cluster.CreateSingletonClusterNode.createSingletonActorSystem;

public class SingletonCluster_Node3
{
    public static void main(String[] args) throws InterruptedException
    {
        int port = 2553;
        String role = ROLES.Worker.toString();
        ActorRef actor = createSingletonActorSystem(port, role, "node3");

//        System.out.println("Sending 1st message :::::::::::::::");
//        actor.tell(String.format("1st message %s from %s", role, port), actor);

        Thread.sleep(50000);
        System.out.println("Sending 2nd message :::::::::::::::");
        actor.tell(String.format("%s from %s", role, port), actor);
    }
}
