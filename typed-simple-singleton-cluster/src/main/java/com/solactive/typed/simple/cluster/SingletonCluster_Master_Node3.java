package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.actor.model.DoWork;
import com.solactive.typed.simple.cluster.cluster.CreateSingletonCluster;
import org.apache.pekko.actor.typed.ActorRef;

public class SingletonCluster_Master_Node3
{

    public static void main(String[] args) throws InterruptedException
    {
        final int port = 2553;
        final String role = ROLES.Master.toString();

        ActorRef<Command> actor = CreateSingletonCluster.startCluster(port, role);

        System.out.println("Sending 1nd message :::::::::::::::");
        actor.tell(new DoWork(String.format("%s from %s", role, port)));

        Thread.sleep(50000);
        System.out.println("Sending 2nd message :::::::::::::::");
        actor.tell(new DoWork(String.format("%s from %s", role, port)));
    }
}
