package com.solactive.typed.simple.cluster;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.cluster.CreateSingletonCluster;
import org.apache.pekko.actor.typed.ActorRef;

public class SingletonCluster_Generic
{

    public static void main(String[] args) throws InterruptedException
    {
        final int port = 2559;

        ActorRef<Command> actor = CreateSingletonCluster.startCluster(port);
    }
}
