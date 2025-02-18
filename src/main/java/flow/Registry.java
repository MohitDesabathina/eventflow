package flow;

import java.util.*;
import java.util.stream.Collectors;

/** An immutable subject/version binding, verified against the producer record on startup. */
final class Registry {
    static final Map<String,String> V1=Map.of("version","int","event","UUID","order","UUID",
        "position","int","step","Step","units","int");
    static final Map<String,Map<String,String>> schemas=Map.of("orders.v1",V1);
    static void verify(String topic,Class<?> record){
        if(!record.isRecord() || !schemas.containsKey(topic))throw new IllegalArgumentException("Unknown contract");
        var fields=Arrays.stream(record.getRecordComponents()).collect(Collectors.toMap(
          x->x.getName(),x->x.getType().getSimpleName()));
        if(!schemas.get(topic).equals(fields))throw new IllegalArgumentException("Breaking schema change");
    }
}
