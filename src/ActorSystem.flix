///
/// An actor system is a type alias for a record that consists of four fields:
///
/// @field `actors`          that declares the actors in the system.
/// @field `startPolicy`     that describes the policy for how actors are started.
/// @field `restartPolicy`   that describes the policy for how actors are restarted if they crash.
/// @field `shutdownPolicy`  that describes the policy for how actors are stopped.
///
pub type alias ActorSystem = {
    actors = Map[String, ActorBehavior],
    startPolicy = ActorPolicy,
    restartPolicy = ActorPolicy,
    shutdownPolicy = ActorPolicy
}

///
/// A running actor system is an opaque type wrapping a sender for system events.
///
pub enum RunningActorSystem(Sender[SystemEvent])

///
/// An actor is identified by its mailbox (sender).
///
pub type alias ActorRef = Mailbox

///
/// An actor directory, used to retrieve mailboxes of actors in the system.
///
pub type alias ActorDirectory = RunningActorSystem

///
/// Internal enum representing the state of an actor.
///
enum InternalActorState {
    ///
    /// An actor that has not been started previously, and has no mailbox.
    ///
    case NotStarted

    ///
    /// An actor that has been started and been assigned a mailbox. The actor could be stopped or crashed now.
    ///
    case Started(State, ActorRef)
}

/// Internal record type for tracking running actors.
/// map: The actors running
/// log: The log of all events that happened
/// restarting: The actors that are currently restarting
/// dynamicActors: Actors dynamically created with parent and category
type alias ActorMap = {
    map = Map[String, (InternalActorState, ActorBehavior, Option[ActorBehavior])],
    log = List[(String, State, State, Int64)],
    restarting = List[String],
    dynamicActors = List[(String, String, String)]
}

///
/// Internal enum for actor actions.
///
enum ActorAction {
    case ActionResume
    case ActionStart
    case ActionRestart
    case ActionStop
}

///
/// Internal enum representing the policy state.
///
enum Policy {
    case PolicyNotStarted
    case PolicyRunning
    case PolicyStopping(Sender[Unit])
}

mod ActorSystem {

    use ActorPolicy.{emptyStartPolicy, emptyShutdownPolicy, emptyRestartPolicy}

    ///
    /// Returns an actor system with an empty configuration.
    ///
    pub def empty(): ActorSystem = {
        actors          = Map.empty(),
        startPolicy     = emptyStartPolicy(),
        shutdownPolicy  = emptyShutdownPolicy(),
        restartPolicy   = emptyRestartPolicy()
    }

    ///
    /// Returns the default mailbox capacity.
    ///
    pub def emptyMailboxCapacity(): Int32 = 1000 * 1000

    ///
    /// Helper to convert State to an Int32 for logging.
    ///
    def stateToInt(st: State): Int32 = match st {
        case State.InTransition       => 0
        case State.Running            => 1
        case State.Stopped            => 2
        case State.ResumablyCrashed   => 3
        case State.NonResumablyCrashed => 4
    }

    ///
    /// Returns the current state of the actors in the system, using state relations and the Actor relation.
    ///
    def statesOfActors(s: ActorSystem, actors: ActorMap): ActorPolicy = {
        // Builds the state relations (Running, InTransition, Stopped, ResumablyCrashed, NonResumablyCrashed)
        let statesRel = Map.foldLeftWithKey((states, actorName, actor) -> {
            let (internalState, _, _) = actor;
            match internalState {
                case InternalActorState.NotStarted                           => states <+> #{Stopped(actorName). }
                case InternalActorState.Started(State.InTransition, _)       => states <+> #{InTransition(actorName). }
                case InternalActorState.Started(State.Running, _)            => states <+> #{Running(actorName). }
                case InternalActorState.Started(State.Stopped, _)            => states <+> #{Stopped(actorName). }
                case InternalActorState.Started(State.ResumablyCrashed, _)   => states <+> #{ResumablyCrashed(actorName). }
                case InternalActorState.Started(State.NonResumablyCrashed, _) => states <+> #{NonResumablyCrashed(actorName). }
            }
        }, #{}, actors#map);

        // Builds the Log relation (using Int32 for state codes)
        let logRel = List.foldLeft((log, data) -> {
            let (actorName, stateBefore, stateAfter, timestamp) = data;
            log <+> #{Log(actorName, stateToInt(stateBefore), stateToInt(stateAfter), timestamp). }
        }, #{}, actors#log);

        // Builds the Actor relation
        let actorsRel = Set.foldLeft((rel, actor: String) -> {
            rel <+> #{Actor(actor). }
        }, #{}, Map.keysOf(s#actors));

        // Builds the Created and Category relations, and fills the Actor relation with dynamic actors
        let createdRel = List.foldLeft((rel, dyn) -> {
            let (name, parent, category) = dyn;
            rel <+> #{Actor(name). Created(parent, name). Category(name, category). }
        }, #{}, actors#dynamicActors);

        // Add the rule for the Sibling relation
        let sibling = #{Sibling(x, y) :- Actor(parent), Created(parent, x), Created(parent, y). };

        let rightNow = 0i64;
        statesRel <+> logRel <+> actorsRel <+> createdRel <+> sibling <+> #{Clock(rightNow). }
    }

    ///
    /// Checks that all the actors are in the Stopped state.
    ///
    def allActorsStopped(state: ActorPolicy): Bool = {
        let inTransition = query state select (name) from InTransition(name);
        let running = query state select (name) from Running(name);
        Vector.isEmpty(inTransition) and Vector.isEmpty(running)
    }

    ///
    /// Starts an actor given its name, behavior, and mailbox sender. Returns the updated map of running actors.
    /// The rc parameter is the shared region where all actor processes are spawned.
    ///
    def startActor(rc: Region[r], actors: ActorMap, controlSender: Sender[SystemEvent], actorName: String, behavior: ActorBehavior, mailboxSender: Sender[Message], mailboxReceiver: Receiver[Message]): ActorMap \ {Chan, NonDet, IO} = {
        // Create the process of the new actor
        spawn (
            match behavior(RunningActorSystem.RunningActorSystem(controlSender), mailboxReceiver, mailboxSender) {
                case ActorResult.Done =>
                    Channel.send(SystemEvent.ActorDone(actorName), controlSender)
                case ActorResult.ResumableCrash(resumableBehavior, _) =>
                    Channel.send(SystemEvent.ActorResumableCrash(actorName, resumableBehavior), controlSender)
                case ActorResult.NonResumableCrash(_) =>
                    Channel.send(SystemEvent.ActorNonResumableCrash(actorName), controlSender)
            }
        ) @ rc;

        // The channel on which the actor will notify us that it has successfully initialized
        let (readySender, readyReceiver) = Channel.unbuffered();

        // Tell the actor to initialize
        Channel.send(Message.Start(readySender), mailboxSender);

        // Spawned process to wait for actor to be ready
        spawn ({
            discard Channel.recv(readyReceiver);
            Channel.send(SystemEvent.ActorReady(actorName), controlSender)
        }) @ rc;

        // Add the actor to the map of running actors. It is now in transition.
        let newLog = match Map.get(actorName, actors#map) {
            case Some((InternalActorState.Started(st, _), _, _)) => (actorName, st, State.InTransition, 0i64)
            case _                                                => (actorName, State.Stopped, State.InTransition, 0i64)
        };
        {
            map = Map.insert(actorName, (InternalActorState.Started(State.InTransition, mailboxSender), behavior, None), actors#map),
            log = newLog :: actors#log
            | actors
        }
    }

    ///
    /// Runs the shutdown policy of an actor system.
    /// Returns the updated actor map after one iteration of the policy, or None if the system should stop.
    ///
    def runShutdownPolicy(_rc: Region[r], s: ActorSystem, actors: ActorMap, _controlSender: Sender[SystemEvent], notifySender: Sender[Unit]): Option[ActorMap] \ {Chan, IO} = {
        println("[system] shutdown policy");
        let currentState = statesOfActors(s, actors);

        let stopQuery = query currentState, s#restartPolicy, s#shutdownPolicy select (actorName) from Stop(actorName);
        let (actors2, n) = Vector.foldLeft((acc, actorName) -> {
            let (m, count) = acc;
            match Map.get(actorName, m#map) {
                case Some((InternalActorState.Started(State.Running, mailbox), _, _)) =>
                    println("!!!!! [system] sending stop to ${actorName}");
                    // Running, Stop => stop the actor
                    Channel.send(Message.Stop, mailbox);
                    (m, count + 1)

                case Some((InternalActorState.Started(State.ResumablyCrashed, mailbox), behavior, resumableBehavior)) =>
                    // ResumablyCrashed, Stop => change state to stopped
                    println("[system] setting crashed1 to stop: ${actorName}");
                    ({
                        map = Map.insert(actorName, (InternalActorState.Started(State.Stopped, mailbox), behavior, resumableBehavior), m#map),
                        log = (actorName, State.ResumablyCrashed, State.Stopped, 0i64) :: m#log
                        | m
                    }, count)

                case Some((InternalActorState.Started(State.NonResumablyCrashed, mailbox), behavior, resumableBehavior)) =>
                    // NonResumablyCrashed, Stop => change state to stopped
                    println("[system] setting crashed2 to stop: ${actorName}");
                    ({
                        map = Map.insert(actorName, (InternalActorState.Started(State.Stopped, mailbox), behavior, resumableBehavior), m#map),
                        log = (actorName, State.NonResumablyCrashed, State.Stopped, 0i64) :: m#log
                        | m
                    }, count)

                case _ =>
                    println("[system] non-case for : ${actorName}");
                    // Other cases are no-ops
                    (m, count)
            }
        }, (actors, 0), stopQuery);

        if (n == 0 and allActorsStopped(currentState)) {
            println("[system] fully stopped");
            // System fully stopped
            Channel.send((), notifySender); // Notify the requester of the shutdown
            None
        } else {
            println("[system] still some actors to terminate");
            // Some actors still have to be stopped
            Some(actors2)
        }
    }

    ///
    /// Runs the restart policy of an actor system.
    ///
    def runRestartPolicy(rc: Region[r], s: ActorSystem, actors: ActorMap, controlSender: Sender[SystemEvent]): ActorMap \ {Chan, NonDet, IO} = {
        let currentState = statesOfActors(s, actors);
        let policy = currentState <+> s#startPolicy <+> s#restartPolicy;

        // We just accumulate for each actor, whether it should 1. Stop, 2. Start, 3. Resume, overriding any previous value.
        let m0: Map[String, ActorAction] = Map.empty();

        // The order of the following folds are important: the later folds will take precedence over the previous ones.
        let stopQuery = query policy select (actorName) from Stop(actorName);
        let m1 = Vector.foldLeft((m, actorName) -> Map.insert(actorName, ActorAction.ActionStop, m), m0, stopQuery);

        let startQuery = query policy select (actorName) from Start(actorName);
        let m2 = Vector.foldLeft((m, actorName) -> Map.insert(actorName, ActorAction.ActionStart, m), m1, startQuery);

        let restartQuery = query policy select (actorName) from Restart(actorName);
        let m3 = Vector.foldLeft((m, actorName) -> Map.insert(actorName, ActorAction.ActionRestart, m), m2, restartQuery);

        let resumeQuery = query policy select (actorName) from Resume(actorName);
        let m4 = Vector.foldLeft((m, actorName) -> Map.insert(actorName, ActorAction.ActionResume, m), m3, resumeQuery);

        // Then, we just apply the action for each actor, according to the table.
        Map.foldLeftWithKey((m, actorName, action) -> {
            match action {
                case ActorAction.ActionStart => match Map.get(actorName, m#map) {
                    case Some((InternalActorState.NotStarted, behavior, _)) =>
                        // Start the actor with a new mailbox
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case Some((InternalActorState.Started(State.Stopped, _mailbox), behavior, _)) =>
                        // Start the actor - need new receiver but reuse sender identity concept
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case Some((InternalActorState.Started(State.ResumablyCrashed, _mailbox), behavior, _)) =>
                        // Start the actor with the initial state
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case Some((InternalActorState.Started(State.NonResumablyCrashed, _mailbox), behavior, _)) =>
                        // Start the actor with the initial state
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case _ =>
                        // No-op
                        m
                }
                case ActorAction.ActionRestart => match Map.get(actorName, m#map) {
                    case Some((InternalActorState.Started(State.Running, mailbox), _, _)) =>
                        // If the actor is running, stop it first
                        Channel.send(Message.Stop, mailbox);
                        // Remember that the actor has to be restarted after it successfully stopped
                        {restarting = actorName :: m#restarting | m}
                    case Some((InternalActorState.Started(State.Stopped, _mailbox), behavior, _)) =>
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case Some((InternalActorState.Started(State.ResumablyCrashed, _mailbox), behavior, _)) =>
                        // Start the actor from a fresh initial state
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case Some((InternalActorState.Started(State.NonResumablyCrashed, _mailbox), behavior, _)) =>
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case _ =>
                        // No-op
                        m
                }
                case ActorAction.ActionResume => match Map.get(actorName, m#map) {
                    case Some((InternalActorState.Started(State.Stopped, _mailbox), behavior, _)) =>
                        // Start the actor with the initial state
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case Some((InternalActorState.Started(State.ResumablyCrashed, _mailbox), behavior, resumableBehavior)) =>
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, Option.getWithDefault(behavior, resumableBehavior), sender, receiver)
                    case Some((InternalActorState.Started(State.NonResumablyCrashed, _mailbox), behavior, _)) =>
                        // Start the actor with initial state
                        let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                        startActor(rc, m, controlSender, actorName, behavior, sender, receiver)
                    case _ =>
                        // No-op
                        m
                }
                case ActorAction.ActionStop => match Map.get(actorName, m#map) {
                    case Some((InternalActorState.Started(State.Running, mailbox), _, _)) =>
                        // Stop the actor
                        Channel.send(Message.Stop, mailbox);
                        m
                    case Some((InternalActorState.Started(State.ResumablyCrashed, mailbox), behavior, resumableBehavior)) =>
                        // Change the state of the crashed actor to stopped
                        {
                            map = Map.insert(actorName, (InternalActorState.Started(State.Stopped, mailbox), behavior, resumableBehavior), m#map),
                            log = (actorName, State.ResumablyCrashed, State.Stopped, 0i64) :: m#log
                            | m
                        }
                    case Some((InternalActorState.Started(State.NonResumablyCrashed, mailbox), behavior, resumableBehavior)) =>
                        // Change the state of the crashed actor to stopped
                        {
                            map = Map.insert(actorName, (InternalActorState.Started(State.Stopped, mailbox), behavior, resumableBehavior), m#map),
                            log = (actorName, State.NonResumablyCrashed, State.Stopped, 0i64) :: m#log
                            | m
                        }
                    case _ =>
                        // No-op
                        m
                }
            }
        }, actors, m4)
    }

    ///
    /// Restart all actors that are "restarting" (have been sent a Stop signal) and have successfully stopped or crashed.
    ///
    def startRestartingActors(rc: Region[r], actors: ActorMap, controlSender: Sender[SystemEvent]): ActorMap \ {Chan, NonDet, IO} = {
        let (actors2, restartingList) = List.foldLeft((acc, actorName) -> {
            let (m, notRestarted) = acc;
            match Map.get(actorName, m#map) {
                case Some((InternalActorState.Started(State.Stopped, _mailbox), behavior, _)) =>
                    // The actor successfully stopped, start it again
                    let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                    (startActor(rc, m, controlSender, actorName, behavior, sender, receiver), notRestarted)
                case Some((InternalActorState.Started(State.ResumablyCrashed, _mailbox), behavior, _)) =>
                    // The actor crashed (probably when stopping), start it again
                    let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                    (startActor(rc, m, controlSender, actorName, behavior, sender, receiver), notRestarted)
                case Some((InternalActorState.Started(State.NonResumablyCrashed, _mailbox), behavior, _)) =>
                    // The actor crashed (probably when stopping), start it again
                    let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                    (startActor(rc, m, controlSender, actorName, behavior, sender, receiver), notRestarted)
                case _ =>
                    // The actor is still running, don't start it now.
                    (m, actorName :: notRestarted)
            }
        }, (actors, Nil), actors#restarting);
        // Only keep actors that have not been restarted as "restarting" actors
        {restarting = restartingList | actors2}
    }

    ///
    /// Run the current policy. Returns the updated actor map, as well as the next state of the policy.
    ///
    def runPolicy(rc: Region[r], s: ActorSystem, actors: ActorMap, controlSender: Sender[SystemEvent], policy: Policy): Option[(ActorMap, Policy)] \ {Chan, NonDet, IO} = {
        let result = match policy {
            case Policy.PolicyNotStarted    => Some((actors, policy))
            case Policy.PolicyRunning       => Some((runRestartPolicy(rc, s, actors, controlSender), Policy.PolicyRunning))
            case Policy.PolicyStopping(c)   => Option.map(a -> (a, Policy.PolicyStopping(c)), runShutdownPolicy(rc, s, actors, controlSender, c))
        };
        // Restart the actors that have to be restarted
        Option.map(res -> (startRestartingActors(rc, fst(res), controlSender), snd(res)), result)
    }

    ///
    /// Runs the policy and recurses.
    ///
    def runPolicyAndRecurse(rc: Region[r], s: ActorSystem, actors: ActorMap, controlSender: Sender[SystemEvent], controlReceiver: Receiver[SystemEvent], policy: Policy): Unit \ {Chan, NonDet, IO} =
        match runPolicy(rc, s, actors, controlSender, policy) {
            case Some((actors2, policy2)) => actorSystemLoop(rc, s, actors2, controlSender, controlReceiver, policy2)
            case None                     => ()
        }

    ///
    /// The main loop of the actor system, handling messages over the control channel.
    ///
    def actorSystemLoop(rc: Region[r], s: ActorSystem, actors: ActorMap, controlSender: Sender[SystemEvent], controlReceiver: Receiver[SystemEvent], policy: Policy): Unit \ {Chan, NonDet, IO} = {
        let timeout = Channel.timeout(1, TimeUnit.Seconds);
        select {
            case event <- recv(controlReceiver) => match event {
                case SystemEvent.SystemStart =>
                    runPolicyAndRecurse(rc, s, actors, controlSender, controlReceiver, Policy.PolicyRunning)

                case SystemEvent.SystemShutdown(c) =>
                    runPolicyAndRecurse(rc, s, actors, controlSender, controlReceiver, Policy.PolicyStopping(c))

                case SystemEvent.SendMessage(actorName, msg, c) =>
                    match Map.get(actorName, actors#map) {
                        case Some((InternalActorState.Started(State.Running, mailbox), _, _)) =>
                            Channel.send(msg, mailbox);
                            Channel.send(true, c)
                        case Some(_) => Channel.send(false, c) // Actor not running
                        case _       => Channel.send(false, c) // Actor not found
                    };
                    // We don't run the policy here because that's an external event and had no way of making the actor system progress.
                    actorSystemLoop(rc, s, actors, controlSender, controlReceiver, policy)

                case SystemEvent.GetActor(actorName, c) =>
                    let mb = Option.flatMap(act -> match act {
                        case (InternalActorState.Started(_, mailbox), _, _) => Some(mailbox)
                        case _                                               => None
                    }, Map.get(actorName, actors#map));
                    Channel.send(mb, c);
                    actorSystemLoop(rc, s, actors, controlSender, controlReceiver, policy)

                case SystemEvent.CreateActor(parent, beh, category, replySender) =>
                    let (sender, receiver) = Channel.buffered(emptyMailboxCapacity());
                    let actorName = "${category}${0i64}";
                    let actors2 = startActor(rc, actors, controlSender, actorName, beh, sender, receiver);
                    let actors3 = {dynamicActors = (actorName, parent, category) :: actors2#dynamicActors | actors2};
                    Channel.send(sender, replySender);
                    runPolicyAndRecurse(rc, s, actors3, controlSender, controlReceiver, policy)

                case SystemEvent.ActorReady(actorName) =>
                    let actors2 = match Map.get(actorName, actors#map) {
                        case Some((InternalActorState.Started(State.InTransition, mailbox), behavior, resumableBehavior)) =>
                            // The actor has initialized and is now running
                            {
                                map = Map.insert(actorName, (InternalActorState.Started(State.Running, mailbox), behavior, resumableBehavior), actors#map),
                                log = (actorName, State.InTransition, State.Running, 0i64) :: actors#log
                                | actors
                            }
                        case _ =>
                            // Ignore ready message if the actor is not in transition
                            actors
                    };
                    runPolicyAndRecurse(rc, s, actors2, controlSender, controlReceiver, policy)

                case SystemEvent.ActorDone(actorName) =>
                    let actors2 = match Map.get(actorName, actors#map) {
                        case Some((InternalActorState.Started(State.Running, mailbox), behavior, resumableBehavior)) =>
                            {
                                map = Map.insert(actorName, (InternalActorState.Started(State.Stopped, mailbox), behavior, resumableBehavior), actors#map),
                                log = (actorName, State.Running, State.Stopped, 0i64) :: actors#log
                                | actors
                            }
                        case _ =>
                            actors
                    };
                    runPolicyAndRecurse(rc, s, actors2, controlSender, controlReceiver, policy)

                case SystemEvent.ActorResumableCrash(actorName, resumableBehavior) =>
                    let actors2 = match Map.get(actorName, actors#map) {
                        case Some((InternalActorState.Started(st, mailbox), behavior, _)) =>
                            {
                                map = Map.insert(actorName, (InternalActorState.Started(State.ResumablyCrashed, mailbox), behavior, Some(resumableBehavior)), actors#map),
                                log = (actorName, st, State.ResumablyCrashed, 0i64) :: actors#log
                                | actors
                            }
                        case _ =>
                            actors
                    };
                    runPolicyAndRecurse(rc, s, actors2, controlSender, controlReceiver, policy)

                case SystemEvent.ActorNonResumableCrash(actorName) =>
                    let actors2 = match Map.get(actorName, actors#map) {
                        case Some((InternalActorState.Started(st, mailbox), behavior, resumableBehavior)) =>
                            {
                                map = Map.insert(actorName, (InternalActorState.Started(State.NonResumablyCrashed, mailbox), behavior, resumableBehavior), actors#map),
                                log = (actorName, st, State.NonResumablyCrashed, 0i64) :: actors#log
                                | actors
                            }
                        case _ =>
                            actors
                    };
                    runPolicyAndRecurse(rc, s, actors2, controlSender, controlReceiver, policy)
            }

            case _ <- recv(timeout) =>
                // Run the policy every second if nothing else happened
                runPolicyAndRecurse(rc, s, actors, controlSender, controlReceiver, policy)
        }
    }

    ///
    /// Starts the given actor system `s` asynchronously and runs the given function with a handle to the running system.
    /// The system is automatically shut down after the function returns.
    ///
    pub def withActorSystem(s: ActorSystem, f: RunningActorSystem -> a \ ef): a \ {Chan, NonDet, IO, ef} = region rc {
        let (controlSender, controlReceiver) = Channel.buffered(10);
        let actors = Map.foldLeftWithKey((m, actorName, behavior) ->
            Map.insert(actorName, (InternalActorState.NotStarted, behavior, None), m),
            Map.empty(), s#actors);
        let initialActorMap: ActorMap = {map = actors, log = Nil, restarting = Nil, dynamicActors = Nil};
        spawn actorSystemLoop(rc, s, initialActorMap, controlSender, controlReceiver, Policy.PolicyNotStarted) @ rc;
        Channel.send(SystemEvent.SystemStart, controlSender);
        let running = RunningActorSystem.RunningActorSystem(controlSender);
        let result = f(running);
        shutdown(running);
        result
    }

    ///
    /// Composes two actor systems into a single one, if they can be joined.
    /// Names of actors in both systems have to be distinct.
    /// Policies are joined, which might not be what you want. In that case, it is a good idea to redefine the policies after composing the systems.
    ///
    pub def compose(s1: ActorSystem, s2: ActorSystem): Option[ActorSystem] =
        if (Map.isEmpty(Map.intersection(s1#actors, s2#actors))) {
            // No shared names, we can join
            Some({
                actors = Map.union(s1#actors, s2#actors),
                startPolicy = s1#startPolicy <+> s2#startPolicy,
                restartPolicy = s1#restartPolicy <+> s2#restartPolicy,
                shutdownPolicy = s1#shutdownPolicy <+> s2#shutdownPolicy
            })
        } else {
            // There are some names shared so we can't join the systems
            None
        }

    ///
    /// Initiates a shutdown of the given actor system `s` and waits for its orderly shutdown.
    ///
    pub def shutdown(s: RunningActorSystem): Unit \ {Chan, NonDet} = {
        let RunningActorSystem.RunningActorSystem(sys) = s;
        let (sender, receiver) = Channel.unbuffered();
        Channel.send(SystemEvent.SystemShutdown(sender), sys);
        Channel.recv(receiver)
    }
}
