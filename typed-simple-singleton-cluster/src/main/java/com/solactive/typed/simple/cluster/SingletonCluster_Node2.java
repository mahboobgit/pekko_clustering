package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.actor.model.DoWork;
import org.apache.pekko.actor.typed.ActorRef;

public class


SingletonCluster_Node2
{
    public static void main(String[] args) throws InterruptedException
    {
        int port = 2552;
        String role = ROLES.Master.toString();
        ActorRef<Command> actor = CreateSingletonCluster.startCluster(port, role);


//        System.out.println("Sending 1st message :::::::::::::::");
//        actor.tell(String.format("1st message %s from %s", role, port), actor);

        Thread.sleep(10000);
        System.out.println("Sending 2nd message :::::::::::::::");
        actor.tell(new DoWork(String.format("%s from %s", role, port)));
    }
}
