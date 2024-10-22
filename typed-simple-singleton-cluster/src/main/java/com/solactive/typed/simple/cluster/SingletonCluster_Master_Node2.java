package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.actor.model.DoWork;
import com.solactive.typed.simple.cluster.cluster.CreateSingletonCluster;
import org.apache.pekko.actor.typed.ActorRef;

public class SingletonCluster_Master_Node2
{

    public static void main(String[] args) throws InterruptedException
    {
        final int port = 2552;
        final String role = ROLES.Master.toString();

        ActorRef<Command> actor = CreateSingletonCluster.startCluster(port, role);

        System.out.println("Sending 1nd message :::::::::::::::");
        actor.tell(new DoWork(String.format("%s from %s", role, port)));

        double i =   1;
        while(true) {
            Thread.sleep(5000);
            System.out.println(String.format("Sending %s message :::::::::::::::", i++));
            actor.tell(new DoWork(String.format("%s from %s", role, port)));
        }
    }
}
