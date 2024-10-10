package com.solactive.cluster.singleton.model;

import java.util.ArrayList;
import java.util.List;

public class AggregatedIndices
{
    public List<Index> indices = new ArrayList<>();

    public boolean containsIndex(Indices index)
    {
        return indices.parallelStream().anyMatch( i -> i.Index == index);
    }

    @Override
    public String toString()
    {
        return indices.stream().map(this::getIndexDetail).toString();
    }

    private String getIndexDetail(Index index)
    {
        StringBuilder sb = new StringBuilder();
        sb.append("[Index:").append(index.Index).append("], Instruments:");
        index.instruments.forEach(i -> sb.append(i).append(","));
        return sb.substring(0, sb.length() - 1);
    }
}
