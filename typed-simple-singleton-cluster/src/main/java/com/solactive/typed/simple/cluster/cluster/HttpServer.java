package com.solactive.typed.simple.cluster.cluster;

import org.apache.pekko.cluster.ClusterEvent;
import org.apache.pekko.cluster.Member;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.typed.Cluster;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.http.javadsl.model.ContentTypes;
import org.apache.pekko.http.javadsl.model.MediaTypes;
import org.apache.pekko.http.javadsl.model.headers.RawHeader;
import org.apache.pekko.http.javadsl.server.Route;
import org.apache.pekko.http.javadsl.Http;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;

import java.io.Serializable;
import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.apache.pekko.http.javadsl.server.Directives.*;


public class HttpServer
{
  private final ActorSystem<?> actorSystem;
  public static final Logger logger = LoggerFactory.getLogger(HttpServer.class);

  public static void start(ActorSystem<?> actorSystem, int constantToAddToServicePortToClusterDashboardPort) {
    Member member = Cluster.get(actorSystem).selfMember();
    final int port = memberPort(member);
    final String host = memberHost(member);

    int httpPort = port + constantToAddToServicePortToClusterDashboardPort; // 7000;

    try
    {
      new HttpServer(host, httpPort, actorSystem);
      logger.info("HTTP Server started on http://{}:{}", host, httpPort);
    }
    catch (Exception e)
    {
      logger.error("Failed to start HTTP Server {}:{}.", host, httpPort, e);
    }
  }

  private HttpServer(String host, int port, ActorSystem<?> actorSystem) {
    this.actorSystem = actorSystem;
    start(host, port);
  }

  private HttpServer(int port, ActorSystem<?> actorSystem) {
    this.actorSystem = actorSystem;
    start(port);
  }

  private void start(String host, int port)
  {
    Http.get(actorSystem).newServerAt(host, port).bind(route());
    log().info("HTTP Server started on port {}:{}", host, port);
  }

  private void start(int port)
  {
    start("localhost", port);
  }

  private Route route() {
    return concat(
        path("", () -> getFromResource("static/dashboard.html", ContentTypes.TEXT_HTML_UTF8)),
        path("dashboard.html", () -> getFromResource("static/dashboard.html", ContentTypes.TEXT_HTML_UTF8)),
        path("dashboard.js", () -> getFromResource("static/dashboard.js", ContentTypes.APPLICATION_JSON)),
        path("p5.js", () -> getFromResource("static/p5.js", ContentTypes.APPLICATION_JSON)),
        path("static/favicon.ico", () -> getFromResource("static/favicon.ico", MediaTypes.IMAGE_X_ICON.toContentType())),
        path("cluster-state", this::clusterState)
    );
  }

  private Route clusterState() {
    return get(
      () -> respondWithHeader(RawHeader.create("Access-Control-Allow-Origin", "*"),
      () -> complete(loadNodes(actorSystem).toJson()))
    );
  }

  private static Nodes loadNodes(ActorSystem<?> actorSystem) {
    final Cluster cluster = Cluster.get(actorSystem);
    final ClusterEvent.CurrentClusterState clusterState = cluster.state();

    final Set<Member> unreachable = clusterState.getUnreachable();

    final Optional<Member> old = StreamSupport.stream(clusterState.getMembers().spliterator(), false)
        .filter(member -> member.status().equals(MemberStatus.up()))
        .filter(member -> !(unreachable.contains(member)))
        .reduce((older, member) -> older.isOlderThan(member) ? older : member);

    final Member oldest = old.orElse(cluster.selfMember());

    final List<Integer> seedNodePorts = seedNodePorts(actorSystem);

    final Nodes nodes = new Nodes(
        memberPort(cluster.selfMember()),
        cluster.selfMember().address().equals(clusterState.getLeader()),
        oldest.equals(cluster.selfMember()));

    StreamSupport.stream(clusterState.getMembers().spliterator(), false)
        .forEach(new Consumer<Member>() {
          @Override
          public void accept(Member member) {
            nodes.add(member, leader(member), oldest(member), seedNode(member));
          }

          private boolean leader(Member member) {
            return member.address().equals(clusterState.getLeader());
          }

          private boolean oldest(Member member) {
            return oldest.equals(member);
          }

          private boolean seedNode(Member member) {
            return seedNodePorts.contains(memberPort(member));
          }
        });

    clusterState.getUnreachable()
        .forEach(nodes::addUnreachable);

    return nodes;
  }

  private Logger log() {
    return actorSystem.log();
  }

  private static boolean isValidPort(int port) {
    return port >= 2551 && port <= 2569;
  }

  private static int memberPort(Member member)
  {
    final Option<Object> portOption = member.address().port();
    return portOption.isDefined()
        ? Integer.parseInt(portOption.get().toString())
        : 0;
  }

  private static String memberHost(Member member)
  {
    final Option<String> hostOption = member.address().host();
    return hostOption.isDefined()
          ? hostOption.get().toString()
          : "localhost";
  }


  private static List<Integer> seedNodePorts(ActorSystem<?> actorSystem) {
    return actorSystem.settings().config().getList("pekko.cluster.seed-nodes")
        .stream().map(s -> s.unwrapped().toString())
        .map(s -> {
          final String[] split = s.split(":");
          return split.length == 0 ? 0 : Integer.parseInt(split[split.length - 1]);
        }).collect(Collectors.toList());
  }

  public static class Nodes implements Serializable {
    private static final long serialVersionUID = 1L;
    public final int selfPort;
    public final boolean leader;
    //public final boolean oldest;
    public List<Node> nodes = new ArrayList<>();

    public Nodes(int selfPort, boolean leader, boolean oldest) {
      this.selfPort = selfPort;
      this.leader = leader;
      //this.oldest = oldest;
    }

    void add(Member member, boolean leader, boolean oldest, boolean seedNode) {
      final String host = memberHost(member);
      final int port = memberPort(member);
      Set<String> roles = member.getRoles();
      nodes.add(new Node(host, port, state(member.status()), memberStatus(member.status()), leader, oldest, seedNode, roles));
//      if (isValidPort(port)) {
//        nodes.add(new Node(port, state(member.status()), memberStatus(member.status()), leader, oldest, seedNode, roles));
//      }
    }

    void addUnreachable(Member member) {
      final String host = memberHost(member);
      final int port = memberPort(member);
      Set<String> roles = member.getRoles();
      Node node = new Node(host, port, "unreachable", "unreachable", false, false, false, roles);
      nodes.remove(node);
      nodes.add(node);

//      if (isValidPort(port)) {
//        Node node = new Node(port, "unreachable", "unreachable", false, false, false, roles);
//        nodes.remove(node);
//        nodes.add(node);
//      }
    }

    private static String state(MemberStatus memberStatus)
    {
      if (memberStatus.equals(MemberStatus.down())) {
        return "down";
      } else if (memberStatus.equals(MemberStatus.joining())) {
        return "starting";
      } else if (memberStatus.equals(MemberStatus.weaklyUp())) {
        return "starting";
      } else if (memberStatus.equals(MemberStatus.up())) {
        return "up";
      } else if (memberStatus.equals(MemberStatus.exiting())) {
        return "stopping";
      } else if (memberStatus.equals(MemberStatus.leaving())) {
        return "stopping";
      } else if (memberStatus.equals(MemberStatus.removed())) {
        return "stopping";
      } else {
        return "offline";
      }
    }

    private static String memberStatus(MemberStatus memberStatus) {
      if (memberStatus.equals(MemberStatus.down())) {
        return "down";
      } else if (memberStatus.equals(MemberStatus.joining())) {
        return "joining";
      } else if (memberStatus.equals(MemberStatus.weaklyUp())) {
        return "weaklyup";
      } else if (memberStatus.equals(MemberStatus.up())) {
        return "up";
      } else if (memberStatus.equals(MemberStatus.exiting())) {
        return "exiting";
      } else if (memberStatus.equals(MemberStatus.leaving())) {
        return "leaving";
      } else if (memberStatus.equals(MemberStatus.removed())) {
        return "removed";
      } else {
        return "unknown";
      }
    }

    String toJson() {
      final ObjectWriter ow = new ObjectMapper().writer().withDefaultPrettyPrinter();
      try {
        return ow.writeValueAsString(this);
      } catch (JsonProcessingException e) {
        return String.format("{ \"error\" : \"%s\" }", e.getMessage());
      }
    }
  }

  public static class Node implements Serializable {
    private static final long serialVersionUID = 1L;
    public final String host;
    public final int port;
    public final String state;
    public final String memberState;
    public final boolean leader;
    public final boolean oldest;
    public final boolean seedNode;
    public final Set<String> roles;

    public Node(String host, int port, String state, String memberState, boolean leader, boolean oldest, boolean seedNode, Set<String> roles) {
      this.host = host;
      this.port = port;
      this.state = state;
      this.memberState = memberState;
      this.leader = leader;
      this.oldest = oldest;
      this.seedNode = seedNode;
      this.roles = roles;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;
      Node node = (Node) o;
      return Objects.equals(port, node.port);
    }

    @Override
    public int hashCode() {
      return Objects.hash(port);
    }
  }
}