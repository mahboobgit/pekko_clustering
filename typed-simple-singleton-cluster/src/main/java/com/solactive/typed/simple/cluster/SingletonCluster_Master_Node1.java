package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.actor.model.DoWork;
import com.solactive.typed.simple.cluster.cluster.CreateSingletonCluster;
import org.apache.pekko.actor.typed.ActorRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SingletonCluster_Master_Node1
{
    static Logger logger = LoggerFactory.getLogger(SingletonCluster_Master_Node1.class);
    public static void main(String[] args) throws InterruptedException
    {
        final int port = 2551;
        final String role = ROLES.Master.toString();

        ActorRef<Command> actor = CreateSingletonCluster.startCluster(port, role);

        logger.info("Sending 1nd message :::::::::::::::");
        System.out.println("Sending 1nd message :::::::::::::::");
        actor.tell(new DoWork(String.format("%s from %s", role, port)));

        double i = 1;
        while(true) {
            Thread.sleep(5000);
            String message = String.format("Sending %s message :::::::::::::::", i++);
            System.out.println(message);
            logger.info(message);
            actor.tell(new DoWork(String.format("%s from %s", role, port)));
        }
    }


}
