--------------------------- MODULE TokenProtocol ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS N, MaxClock

P == 0..(N - 1)
F == 0..(N - 1)
None == N

Forks(i, ts) == {i, (i + 1 + (ts % (N - 1))) % N}

Max(a, b) == IF a > b THEN a ELSE b

Older(a, b) == a.ts < b.ts \/ (a.ts = b.ts /\ a.id < b.id)

VARIABLES
    clock,
    state,
    mine,
    pending,
    released,
    holder,
    netReq,
    netRel,
    netTok

vars == <<clock, state, mine, pending, released, holder, netReq, netRel, netTok>>

Init ==
    /\ clock = [p \in P |-> 0]
    /\ state = [p \in P |-> "thinking"]
    /\ mine = [p \in P |-> 0]
    /\ pending = [p \in P |-> {}]
    /\ released = [p \in P |-> [q \in P |-> 0]]
    /\ holder = [f \in F |-> f]
    /\ netReq = {}
    /\ netRel = {}
    /\ netTok = {}

Purge(S, q, ts) == {r \in S : ~(r.id = q /\ r.ts <= ts)}

Hungry(p) ==
    /\ state[p] = "thinking"
    /\ clock[p] < MaxClock
    /\ LET ts == clock[p] + 1
           r  == [ts |-> ts, id |-> p]
       IN  /\ clock' = [clock EXCEPT ![p] = ts]
           /\ state' = [state EXCEPT ![p] = "hungry"]
           /\ mine' = [mine EXCEPT ![p] = ts]
           /\ pending' = [pending EXCEPT ![p] = @ \cup {r}]
           /\ netReq' = netReq \cup {[to |-> q, req |-> r] : q \in P \ {p}}
    /\ UNCHANGED <<released, holder, netRel, netTok>>

RecvReq(m) ==
    /\ LET q == m.to IN
       /\ clock' = [clock EXCEPT ![q] = Max(@, m.req.ts) + 1]
       /\ pending' = IF m.req.ts > released[q][m.req.id]
                     THEN [pending EXCEPT ![q] = @ \cup {m.req}]
                     ELSE pending
    /\ netReq' = netReq \ {m}
    /\ UNCHANGED <<state, mine, released, holder, netRel, netTok>>

RecvRel(m) ==
    /\ LET q == m.to IN
       /\ released' = [released EXCEPT ![q][m.from] = Max(@, m.ts)]
       /\ pending' = [pending EXCEPT ![q] = Purge(@, m.from, m.ts)]
    /\ netRel' = netRel \ {m}
    /\ UNCHANGED <<clock, state, mine, holder, netReq, netTok>>

Needing(p, f) == {r \in pending[p] : f \in Forks(r.id, r.ts)}
Oldest(S) == CHOOSE r \in S : \A s \in S : r = s \/ Older(r, s)

Give(p, f) ==
    /\ holder[f] = p
    /\ ~(state[p] = "eating" /\ f \in Forks(p, mine[p]))
    /\ Needing(p, f) # {}
    /\ LET best == Oldest(Needing(p, f)) IN
       /\ best.id # p
       /\ holder' = [holder EXCEPT ![f] = None]
       /\ netTok' = netTok \cup {[to |-> best.id, fork |-> f, rel |-> released[p]]}
    /\ UNCHANGED <<clock, state, mine, pending, released, netReq, netRel>>

RecvTok(m) ==
    /\ LET q == m.to
           rel == [x \in P |-> Max(released[q][x], m.rel[x])]
       IN  /\ holder' = [holder EXCEPT ![m.fork] = q]
           /\ released' = [released EXCEPT ![q] = rel]
           /\ pending' = [pending EXCEPT ![q] = {r \in @ : r.ts > rel[r.id]}]
    /\ netTok' = netTok \ {m}
    /\ UNCHANGED <<clock, state, mine, netReq, netRel>>

StartEat(p) ==
    /\ state[p] = "hungry"
    /\ \A f \in Forks(p, mine[p]) : holder[f] = p
    /\ state' = [state EXCEPT ![p] = "eating"]
    /\ UNCHANGED <<clock, mine, pending, released, holder, netReq, netRel, netTok>>

Done(p) ==
    /\ state[p] = "eating"
    /\ state' = [state EXCEPT ![p] = "thinking"]
    /\ released' = [released EXCEPT ![p][p] = mine[p]]
    /\ pending' = [pending EXCEPT ![p] = Purge(@, p, mine[p])]
    /\ netRel' = netRel \cup {[to |-> q, from |-> p, ts |-> mine[p]] : q \in P \ {p}}
    /\ mine' = [mine EXCEPT ![p] = 0]
    /\ UNCHANGED <<clock, holder, netReq, netTok>>

Next ==
    \/ \E p \in P : Hungry(p) \/ StartEat(p) \/ Done(p)
    \/ \E p \in P, f \in F : Give(p, f)
    \/ \E m \in netReq : RecvReq(m)
    \/ \E m \in netRel : RecvRel(m)
    \/ \E m \in netTok : RecvTok(m)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

TypeOK ==
    /\ state \in [P -> {"thinking", "hungry", "eating"}]
    /\ holder \in [F -> P \cup {None}]

UniqueToken ==
    \A f \in F :
        LET inFlight == Cardinality({m \in netTok : m.fork = f}) IN
        /\ inFlight <= 1
        /\ (holder[f] = None) <=> (inFlight = 1)

EatingHoldsTokens == \A p \in P : state[p] = "eating" => \A f \in Forks(p, mine[p]) : holder[f] = p
MutualExclusion ==
    \A p, q \in P : (p # q /\ state[p] = "eating" /\ state[q] = "eating")
                    => Forks(p, mine[p]) \cap Forks(q, mine[q]) = {}

NoStarvation == \A p \in P : (state[p] = "hungry") ~> (state[p] = "eating")
=============================================================================
