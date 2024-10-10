package com.solactive.cluster.singleton;

import com.solactive.cluster.singleton.model.Indices;
import com.solactive.cluster.singleton.model.Instrument;
import com.solactive.cluster.singleton.model.SampleInstruments;
import org.apache.pekko.actor.ActorRef;

import java.util.Random;
import java.util.Timer;
import java.util.TimerTask;

public class BB2
{
    public static void main(String[] args) {

        ActorRef indexAggregator_2553  = SingletonMasterApp.createSingletonActorSystem(2553, "BB");

        final Random rand = new Random();
        int min = 0;
        int max = 3;

        Instrument instrument = new Instrument();
        instrument.index = Indices.INDEX1;

        Timer timer = new Timer();
        timer.schedule(new TimerTask() {
            @Override
            public void run()
            {
                int randomNum = rand.nextInt((max - min) + 1) + min;
                instrument.index = randomNum % 2 == 0 ? Indices.INDEX1 : Indices.INDEX3;
                instrument.instrument = SampleInstruments.instruments.get(randomNum);
                indexAggregator_2553.tell(instrument, ActorRef.noSender());
            }
        }, 0, 1000);

    }
}
