package com.solactive.typed.simple.cluster.actor;

import com.solactive.typed.simple.cluster.actor.model.Command;
import com.solactive.typed.simple.cluster.actor.model.DoWork;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;

public class Worker extends AbstractBehavior<Command>
{

    public Worker(ActorContext<Command> context)
    {
        super(context);
        getContext().getLog().info("############### Worker created ###############");
    }

    public static Behavior<Command> create()
    {
        System.out.println("###############  Behavior set ###############");
        return Behaviors.setup(Worker::new);
    }


    @Override
    public Receive<Command> createReceive()
    {
        return newReceiveBuilder()
                .onMessage(DoWork.class, this::onDoWork)
                .build();

//        return newReceiveBuilder()
//                .onMessage(ReadyForWork.class, msg -> ready()) //Change the behavior to ready state
//                .build();
    }

//    private Behavior<Command> ready()
//    {
//        return newReceiveBuilder()
//                .onMessage(DoWork.class, this::onDoWork)
//                .build();
//    }

    private Behavior<Command> onDoWork(DoWork doWork)
    {
        System.out.println("############################################# -> MESSAGE: " + doWork.message);
        getContext().getLog().info("############################################# -> MESSAGE: {}", doWork.message);
        return this;
    }

}
