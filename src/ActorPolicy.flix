///
/// A type alias for the row type of an actor policy.
///
/// Relations:
/// - Actor(name: String) - represents actors in the system
/// - ActorState(name: String, state: State) - current state of an actor
/// - DependsOn(name1: String, name2: String) - dependencies between actors
/// - Start(name: String) - actors that should be started
/// - Stop(name: String) - actors that should be stopped
/// - Restart(name: String) - actors that should be restarted with fresh state
/// - Resume(name: String) - actors that should be resumed from last good state
/// - Log(name: String, last: State, next: State, timestamp: Int64) - transition history
/// - Clock(timestamp: Int64) - current time
/// - Blocked(name: String) - auxiliary relation for dependency checking
/// - Sibling(name1: String, name2: String) - actors with same parent
/// - Created(parent: String, child: String) - parent-child relationship
/// - Category(name: String, category: String) - categorization of actors
///
pub type alias ActorPolicy = #{
    Actor(String),
    DependsOn(String, String),
    Start(String),
    Stop(String),
    Restart(String),
    Resume(String),
    Log(String, Int32, Int32, Int64),
    Clock(Int64),
    Blocked(String),
    Sibling(String, String),
    Created(String, String),
    Category(String, String),
    Running(String),
    InTransition(String),
    Stopped(String),
    ResumablyCrashed(String),
    NonResumablyCrashed(String)
}

///
/// If an actor policy specifies multiple actions for the same actor then the final action is computed by join:
///
/// Start, Start  => Start
/// Start, Stop   => Start
/// Stop, Start   => Start
/// Resume, Stop  => Resume
/// Stop, Resume  => Resume
/// Start, Resume => Resume
/// Resume, Start => Resume
/// x, x          => x
///

///
/// An action is combined with an actor state according to the following table:
///
/// <<no-state>:
///     - Start     => start the actor.
///     - Stop      => no-op.
///     - Resume    => no-op.
/// InTransition (actor is changing its state):
///     - Start     => no-op.
///     - Stop      => no-op.
///     - Resume    => no-op.
///  Running:
///     - Start     => no-op.
///     - Stop      => stop the actor.
///     - Resume    => no-op.
///  Stopped:
///     - Start     => start the actor.
///     - Stop      => no-op.
///     - Resume    => start the actor (with the initial state).
/// ResumablyCrashed:
///     - Start     => restart the actor with the initial state. (required to allow a reset of the actor)
///     - Stop      => change state to stopped (clears the error) (required to allow the error to be cleared).
///     - Resume    => resume.
/// NonResumablyCrashed:
///     - Start     => start the actor with initial state.
///     - Stop      => change state to stopped (clears the error).
///     - Resume    => start the actor with initial state.
///

mod ActorPolicy {

    ///
    /// Returns the empty start policy.
    ///
    pub def emptyStartPolicy(): ActorPolicy = #{
        // Compute the transitive closure of the DependsOn relation.
        DependsOn(x, z) :- DependsOn(x, y), DependsOn(y, z).

        // Compute the actors that are waiting for one or more of its dependencies to be running.
        // Note1: An actor is *not* blocked if it depends on itself. This allows actors in cyclic dependencies to be started.
        // Note2: An actor that has no dependencies is trivially *never* blocked.
        Blocked(x) :- DependsOn(x, y), not Running(y), not DependsOn(x, x).

        // Start actors that are not blocked.
        Start(x) :- Actor(x), not Blocked(x).
    }

    ///
    /// Returns a policy that immediately starts all actors regardless of their dependencies.
    ///
    pub def immediatelyStartAllPolicy(): ActorPolicy = #{
        Start(actor) :- Actor(actor).
    }

    ///
    /// Returns the empty shutdown policy.
    ///
    pub def emptyShutdownPolicy(): ActorPolicy = #{
        // Compute the transitive closure of the DependsOn relation.
        DependsOn(x, z) :- DependsOn(x, y), DependsOn(y, z).

        // Compute the actors that are waiting for one or more of its dependencies to be stopped.
        // Note1: An actor is *not* blocked if it depends on itself. This allows actors in cyclic dependencies to be stopped.
        // Note2: An actor that no-one depends on is trivially *never* blocked.
        Blocked(x) :- DependsOn(y, x), Running(y), not DependsOn(x, x).

        // Stop actors that are not blocked.
        Stop(x) :- Actor(x), Running(x), not Blocked(x).
    }

    ///
    /// Returns a policy that immediately shuts down all actors regardless of their dependencies.
    ///
    pub def immediatelyShutdownAllPolicy(): ActorPolicy = #{
        Stop(actor) :- Running(actor).
    }

    ///
    /// Returns the empty restart policy.
    ///
    pub def emptyRestartPolicy(): ActorPolicy = oneForOneRestartPolicy()

    ///
    /// Returns a restart policy that restarts an actor when it crashes.
    ///
    pub def oneForOneRestartPolicy(): ActorPolicy = #{
        Resume(x) :- ResumablyCrashed(x).
        Start(x) :- NonResumablyCrashed(x).
    }

    ///
    /// Returns a restart policy that restarts an actor along with its siblings when it crashes.
    ///
    pub def oneForAllRestartPolicy(): ActorPolicy = oneForOneRestartPolicy() <+> #{
        Start(x) :- Sibling(x, y), ResumablyCrashed(y).
        Start(x) :- Sibling(x, y), NonResumablyCrashed(y).
    }

}
