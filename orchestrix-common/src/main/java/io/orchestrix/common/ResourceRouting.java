package io.orchestrix.common;

public final class ResourceRouting {
    /** Maps a resource to its stable owner. @param resource resource ID @param shards number of shard processes @return node ID */
    public static String node(String resource, int shards) {
        long index;
        try { index = Long.parseLong(resource.substring(1)) - 1; }
        catch (RuntimeException e) { index = resource.hashCode(); }
        return "ResourceNode-" + (char) ('A' + Math.floorMod(index, shards));
    }
}
