package com.solactive.cluster.singleton.actor;

import com.solactive.cluster.singleton.model.AggregatedIndices;
import com.solactive.cluster.singleton.model.Command;
import com.solactive.cluster.singleton.model.Index;
import com.solactive.cluster.singleton.model.Instrument;
import org.apache.pekko.actor.AbstractLoggingActor;
import org.apache.pekko.actor.Props;
import org.apache.pekko.japi.pf.ReceiveBuilder;
import scala.PartialFunction;
import scala.runtime.BoxedUnit;

import java.util.Optional;

public class IndexAggregatorActor extends AbstractLoggingActor
{
    public static Props props()
    {
        return Props.create(IndexAggregatorActor.class);
    }

    @Override
    public Receive createReceive()
    {
        return new Receive(online(new AggregatedIndices()));
    }

    private PartialFunction<Object, BoxedUnit> online(AggregatedIndices aggregatedIndices)
    {
        log().info("online for the first time");
        return ReceiveBuilder
                .create()
                .match(Instrument.class, instrument -> aggregateIndices(instrument, aggregatedIndices))
                .match(Command.class, command -> command == Command.SHOW, command -> show(aggregatedIndices))
                .build()
                .onMessage();
    }

    private void aggregateIndices(Instrument instrument, AggregatedIndices aggregatedIndices)
    {
        log().info("[Path: {}] Instrument {} for Index {}", context().self().path() , instrument.instrument, instrument.index);
        Optional<Index> isIndexFound = aggregatedIndices.indices.stream().filter(i -> i.Index == instrument.index).findFirst();
        if(isIndexFound.isPresent())
        {
            Index index = isIndexFound.get();
            index.instruments.add(instrument.instrument);
            context().become(online(aggregatedIndices)); //Maintain the new aggregatedIndices
        }
    }

    private void show(AggregatedIndices aggregatedIndices)
    {
        log().info("[Path: {}] Aggregated indices: {}",context().self().path(), aggregatedIndices);
    }

}
