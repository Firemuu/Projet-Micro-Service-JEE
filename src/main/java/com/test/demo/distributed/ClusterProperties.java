package com.test.demo.distributed;

import java.net.URI;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

public final class ClusterProperties {
    private final int philosopherId;
    private final Map<Integer, URI> members;

    public ClusterProperties(int philosopherId, String memberList) {
        if (philosopherId <= 0) {
            throw new IllegalArgumentException("philosopher.id must be positive");
        }
        this.philosopherId = philosopherId;

        Map<Integer, URI> parsedMembers = new TreeMap<>();
        for (String entry : memberList.split(",")) {
            String[] parts = entry.trim().split("=", 2);
            if (parts.length != 2) {
                throw new IllegalArgumentException("Invalid cluster member: " + entry);
            }
            int id = Integer.parseInt(parts[0].trim());
            URI uri = URI.create(parts[1].trim());
            if (id <= 0 || !("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
                    || uri.getHost() == null) {
                throw new IllegalArgumentException("Invalid cluster member: " + entry);
            }
            if (parsedMembers.putIfAbsent(id, uri) != null) {
                throw new IllegalArgumentException("Duplicate philosopher id: " + id);
            }
        }
        if (parsedMembers.size() < 2) {
            throw new IllegalArgumentException("At least two philosopher services are required");
        }
        for (int id = 1; id <= parsedMembers.size(); id++) {
            if (!parsedMembers.containsKey(id)) {
                throw new IllegalArgumentException("Philosopher ids must be contiguous from 1 to N");
            }
        }
        if (!parsedMembers.containsKey(philosopherId)) {
            throw new IllegalArgumentException("This philosopher is not present in cluster.members");
        }
        members = Collections.unmodifiableMap(parsedMembers);
    }

    public int philosopherId() {
        return philosopherId;
    }

    public int forkCount() {
        return members.size();
    }

    public Map<Integer, URI> members() {
        return members;
    }

    public URI memberUri(int philosopherId) {
        URI uri = members.get(philosopherId);
        if (uri == null) {
            throw new IllegalArgumentException("Unknown philosopher: " + philosopherId);
        }
        return uri;
    }
}
