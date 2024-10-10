package com.solactive.cluster.singleton;

import com.solactive.cluster.singleton.model.Indices;
import com.solactive.cluster.singleton.model.Instrument;
import com.solactive.cluster.singleton.model.SampleInstruments;
import org.apache.pekko.actor.ActorRef;

import java.util.Random;
import java.util.Timer;
import java.util.TimerTask;

public class BB1
{

    public static void main(String[] args)
    {
        ActorRef indexAggregator_2551  = SingletonMasterApp.createSingletonActorSystem(2551, "BB");

        final Random rand = new Random();
        int min = 0;
        int max = 3;

        Instrument instrument = new Instrument();
        int randomNum = rand.nextInt((max - min) + 1) + min;
        instrument.index = randomNum % 2 == 0 ? Indices.INDEX1 : Indices.INDEX3;
        instrument.instrument = SampleInstruments.instruments.get(randomNum);
        indexAggregator_2551.tell(instrument, ActorRef.noSender());


//        Timer timer = new Timer();
//        timer.schedule(new TimerTask() {
//            @Override
//            public void run()
//            {
//                Instrument instrument = new Instrument();
//                int randomNum = rand.nextInt((max - min) + 1) + min;
//                instrument.index = randomNum % 2 == 0 ? Indices.INDEX1 : Indices.INDEX3;
//                instrument.instrument = SampleInstruments.instruments.get(randomNum);
//                indexAggregator_2551.tell(instrument, ActorRef.noSender());
//            }
//        }, 0, 1000);


    }


}
