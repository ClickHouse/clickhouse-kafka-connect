package com.clickhouse.kafka.connect.source.connect.eos;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;

/**
 * Crashes and fixed host ports for the stack's containers. A container killed and started again
 * keeps its file system, so a broker keeps its log and ClickHouse its parts; a fixed host port
 * keeps its address, which Docker would otherwise give a new ephemeral port on every start.
 */
final class ContainerFaults {

    private ContainerFaults() {}

    /** SIGKILL: the process dies at once, with any open transaction or query. */
    static void kill(GenericContainer<?> container) {
        docker().killContainerCmd(container.getContainerId()).exec();
    }

    /** Starts a killed container again, with its file system and port bindings. */
    static void start(GenericContainer<?> container) {
        docker().startContainerCmd(container.getContainerId()).exec();
    }

    /** A free host port for each container port, chosen now. */
    static Map<Integer, Integer> freeHostPorts(int... containerPorts) {
        Map<Integer, Integer> hostPorts = new LinkedHashMap<>();
        for (int port : containerPorts) {
            hostPorts.put(port, freePort());
        }
        return hostPorts;
    }

    /**
     * Binds container ports to the given host ports, so the host side reaches the container at the
     * same address after a restart. Call before the container starts.
     */
    static void bindHostPorts(GenericContainer<?> container, Map<Integer, Integer> hostPorts) {
        List<PortBinding> bindings = new ArrayList<>();
        hostPorts.forEach(
                (containerPort, hostPort) ->
                        bindings.add(
                                new PortBinding(
                                        Ports.Binding.bindPort(hostPort),
                                        new ExposedPort(containerPort))));
        container.withCreateContainerCmdModifier(
                cmd -> cmd.getHostConfig().withPortBindings(bindings));
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static DockerClient docker() {
        return DockerClientFactory.instance().client();
    }
}
