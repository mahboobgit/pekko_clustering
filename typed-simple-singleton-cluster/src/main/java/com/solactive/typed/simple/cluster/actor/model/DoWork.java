package com.solactive.typed.simple.cluster.actor.model;


import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class DoWork implements Command
{
    @JsonCreator
    public DoWork(@JsonProperty("message") String message)
    {
        this.message = message;
    }

    @Override
    public String toString()
    {
        return message;
    }

    public String message;
}
