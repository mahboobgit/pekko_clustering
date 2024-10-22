package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.actor.model.DoWork;
import com.solactive.typed.simple.cluster.cluster.CreateSingletonCluster;
import org.apache.pekko.actor.typed.ActorRef;

public class SingletonCluster_Worker_Node5
{

    public static void main(String[] args) throws InterruptedException
    {
        final int port = 2555;
        final String role = ROLES.Worker.toString();

        ActorRef<Command> actor = CreateSingletonCluster.startCluster(port, role);

        System.out.println("Sending 1nd message :::::::::::::::");
        actor.tell(new DoWork(String.format("%s from %s", role, port)));

        double i = 1;
        while(true) {
            Thread.sleep(5000);
            System.out.println(String.format("Sending %s message :::::::::::::::", i++));
            actor.tell(new DoWork(String.format("%s from %s", role, port)));
        }
    }
}
