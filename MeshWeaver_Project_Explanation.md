# MeshWeaver -- Project Explanation

## 1. Project Overview

**MeshWeaver -- Zero-Dependency P2P Async Task Broker** is a Python
project that allows multiple computers, called *nodes*, to communicate
and share work with one another.

Instead of one computer doing every task, one node can send a task to
another node. The receiving node runs the task and sends the result
back. The project explores how tasks can be shared in a peer-to-peer
network without depending on one central task-broker server.

## 2. Problem the Project Tries to Solve

When an application has many tasks to process, one computer may become
overloaded. Traditional systems often use a central message broker to
distribute work, which can require extra infrastructure.

MeshWeaver explores a peer-to-peer approach. Nodes can discover other
nodes, share information about their available resources, and send tasks
to suitable peers.

## 3. Week 1 -- Basic Communication and Task Execution

During Week 1, I worked on communication between nodes using Python
socket programming and UDP.

-   Created a UDP server and client.
-   Tested communication using a PING message and a PONG response.
-   Used Cloudpickle to serialize Python tasks so they could be sent
    over the network.
-   Implemented remote task execution: one node sends a task, another
    node executes it, and the result is returned.
-   Added tests for communication, serialization, and execution.

**Simple explanation:** Week 1 was about making two nodes communicate
and allowing one node to send a Python task to another node for
execution.

## 4. Week 2 -- Peer Discovery and Resource Monitoring

During Week 2, I worked on helping nodes discover and keep information
about other nodes.

-   Implemented the basic Kademlia Distributed Hash Table (DHT)
    structure.
-   Added node identifiers and XOR-distance-based peer comparison.
-   Implemented routing-table and peer-information handling.
-   Worked on the Gossip Protocol so nodes can exchange information.
-   Added CPU and RAM resource monitoring and stored peer telemetry with
    timestamps.
-   Added tests for the DHT and Gossip functionality.

**Simple explanation:** Week 2 was about helping nodes find other peers
and share information about their CPU and RAM usage.

## 5. Main Technologies Used

  -----------------------------------------------------------------------
  Technology                          Purpose
  ----------------------------------- -----------------------------------
  Python                              Main programming language

  asyncio                             Supports asynchronous operations

  Socket programming                  Enables communication between nodes

  UDP                                 Used for node messages and task
                                      communication

  TCP and SSL/TLS                     Used for reliable, secured TCP
                                      communication

  Cloudpickle                         Serializes Python objects and tasks

  Kademlia DHT                        Helps maintain peer information and
                                      discover nodes

  Gossip Protocol                     Shares peer resource information

  HMAC-SHA256                         Checks the integrity and
                                      authenticity of signed messages

  unittest                            Runs automated tests

  Git and GitHub                      Tracks and stores project code
  -----------------------------------------------------------------------

## 6. How the Main Process Works

1.  A node starts and becomes part of the network.
2.  Nodes communicate and maintain information about peers.
3.  Nodes exchange resource information such as CPU and RAM usage.
4.  A task is created by a requesting node.
5.  The task is serialized and sent to a selected peer.
6.  The receiving peer executes the task.
7.  The result is sent back to the requesting node.

## 7. Work Added After Week 2

The project was extended with additional features:

-   **Task routing:** Selects a peer using available CPU and RAM
    information, with NodeID as a tie-breaker.
-   **Task registry:** Tracks task states and helps prevent duplicate
    execution while a task is being processed or its result is cached.
-   **Retry and reassignment:** Allows the router to try another peer
    for eligible failures.
-   **Security:** Added TLS for TCP communication and HMAC-SHA256
    signatures for signed UDP messages.
-   **Integration improvements:** Added payload-size checks, safer error
    responses, and protection against duplicate pending task IDs.

## 8. Testing and Current Progress

The latest reported full test run completed with **213 tests passing**.
The latest integration-hardening changes were committed and pushed to
the GitHub `main` branch.

Latest reported commit:

`6c939b9 – fix: harden UDP task routing and security`

Automated tests are useful for checking implemented behaviour. However,
passing tests do not by themselves prove that the system is ready for
production. Actual multi-computer LAN testing and further reliability
work remain areas for improvement.

## 9. Short Explanation for a Project Review

"My project is called MeshWeaver. It is a Python-based peer-to-peer task
broker. Its aim is to allow multiple computers to communicate and share
tasks instead of depending on one central task broker. In Week 1, I
implemented basic UDP communication, task serialization, and remote
execution. In Week 2, I worked on peer discovery using Kademlia DHT and
resource monitoring using the Gossip Protocol. Later, I added task
routing, retry handling, duplicate-task protection, and security
features. I have also tested the implementation using automated test
cases."

## 10. Important Terms in Simple Words

-   **Node:** A computer or process participating in the network.
-   **P2P:** Peer-to-peer; nodes communicate directly with one another.
-   **Task broker:** A component that helps distribute tasks to workers.
-   **Serialization:** Converting an object into data that can be sent
    or stored.
-   **DHT:** A distributed way to organise and look up peer information.
-   **Gossip:** A method where nodes share information with other nodes.
-   **Task routing:** Choosing which peer should receive a task.
-   **HMAC:** A method for checking message integrity and authenticity
    using a shared secret.
-   **TLS:** A protocol that protects TCP communication using encryption
    and authentication.

------------------------------------------------------------------------

**Note:** The project title uses the phrase "Zero-Dependency," but the
current implementation uses Cloudpickle as an external package. It is
safer to describe it as a lightweight, peer-to-peer Python task broker
rather than claiming that every component has zero external
dependencies.
