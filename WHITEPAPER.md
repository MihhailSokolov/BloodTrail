# BloodTrail: an in-memory graph engine underneath BloodHound CE

This paper explains how BloodTrail works and why it is built the way it is. It is written for a
reader who knows what a graph is, roughly what a database does, and what BloodHound is used for.
Everything else is explained in [Section 2](#2-background) before it is needed. Sections 3 to 19
then walk through the design and the implementation one component at a time, with references to the
source files and functions involved, so that a reader can move from the explanation straight into
the code.

The paper describes BloodTrail as of release v0.5.0, built against
BloodHound CE v9.6.0 and later, and so against every DAWGS version from v0.8.0 to v1.0.3 that those
releases' images resolve ([§2.4](#24-dawgs-the-layer-between-bloodhound-and-its-database)).
Operator-facing instructions (installation, configuration, troubleshooting) live in the
[README](README.md); measured results live in [BENCHMARK.md](BENCHMARK.md).

---

## Contents

1. [Introduction](#1-introduction)
2. [Background](#2-background)
3. [Design principles](#3-design-principles)
4. [Architecture overview](#4-architecture-overview)
5. [Integration with BloodHound](#5-integration-with-bloodhound)
6. [The in-memory replica](#6-the-in-memory-replica)
7. [Loading the replica from PostgreSQL](#7-loading-the-replica-from-postgresql)
8. [Serving reads](#8-serving-reads)
9. [The shortest-path engine](#9-the-shortest-path-engine)
10. [Query-builder serving](#10-query-builder-serving)
11. [The Cypher interpreter](#11-the-cypher-interpreter)
12. [Write-through](#12-write-through)
13. [The watermark](#13-the-watermark)
14. [Compaction, the snapshot file, and boot](#14-compaction-the-snapshot-file-and-boot)
15. [Memory](#15-memory)
16. [Correctness strategy](#16-correctness-strategy)
17. [Performance](#17-performance)
18. [Deployment](#18-deployment)
19. [Limitations](#19-limitations)

Appendices: [A. Settings](#appendix-a-settings) · [B. Log messages](#appendix-b-log-messages) · [C.
Code map](#appendix-c-code-map) · [D. Glossary](#appendix-d-glossary)

---

## 1. Introduction

### 1.1 The problem

BloodHound CE stores an organisation's Active Directory and Entra ID estate as a graph and answers
questions such as "which accounts can become Domain Admin, and how?" by searching that graph. It
keeps the graph in a database, PostgreSQL or Neo4j, reached through a library called DAWGS.

Databases are good at storing records and looking them up. They are much less good at the search
BloodHound needs most: following chains of relationships many steps deep, across a graph where a few
"hub" nodes (such as the *Domain Users* group) connect to almost everything. PostgreSQL performs
such a search one step at a time, and each step costs query planning, execution and intermediate
tables. Neo4j runs a separate search for every pair of start and end, and a single shipped query can
have more than a hundred million pairs. On a large estate the shipped shortest-path queries take
tens of seconds or do not finish at all. BloodHound's own sizing guidance above 50,000 users is 96
GB of RAM and 12 CPU cores.

### 1.2 The observation

The part of the graph that a path search needs is small: which nodes exist, what kinds they have,
and for each edge its start, its end and its kind. A minimal compressed layout of exactly that
information for 5 million nodes and 50 million edges fits in about 0.6 GB, and a single CPU core
visits every edge of it in under a second (`bench/csrbench`: 580 MB heap after the build, a full
breadth-first search in 857 ms). The data fits in memory comfortably. What is slow is the way the
database searches it.

### 1.3 The approach

BloodTrail keeps BloodHound exactly as it is (its ingest, its analysis, its tagging, its API and its
UI) and keeps PostgreSQL as the place where the graph is durably stored. It adds one component
underneath: a DAWGS **driver** named `bloodtrail`. The driver:

1. keeps a compact **replica** of the whole graph in the memory of the BloodHound process, laid out
   for fast traversal;
2. answers a read from that replica **only when it can guarantee the same answer PostgreSQL would
   give**, and otherwise passes the read, unchanged, to the stock PostgreSQL driver;
3. sends every write to PostgreSQL first, then brings the replica up to date **before** the write
   call returns, so the replica is never stale.

The few known exceptions to the second and third promises are narrow, and
[Section 19](#19-limitations) lists them.

Three independent serving paths share the replica: a shortest-path engine, a recognizer for the
structural queries BloodHound's own code issues, and an interpreter for a large subset of the Cypher
query language, which covers every pre-built query BloodHound ships (on a large graph, a few of them
search for shortest paths beyond the engine's budgets and go to PostgreSQL;
[Section 19](#19-limitations)).

### 1.4 Results at a glance

On a hybrid AD/Entra graph of about one million nodes, 183 benchmark queries (the shipped pre-built
and selector queries, plus queries written to attack BloodTrail's weak spots) took **170.3 s** in
total on stock BloodHound v9.11.2 with PostgreSQL and **6.2 s** with BloodTrail. The slowest shipped
query that stock BloodHound answers, "Shortest paths to Tier Zero / High Value targets", went from
**53 s to 38 ms**, and three queries that end in an error on stock were answered. The costs are memory
(2.67 GiB against 1.00 GiB for the BloodHound container) and slower writes: loading that graph took
9% longer end to end, and its file ingest 18% longer.

On Neo4j, stock BloodHound v9.11.2 is slower still at the large path searches: five shipped queries
did not finish within 90 seconds, and two of those not within 10 minutes. Over the 179 queries that
all three answer, Neo4j took 87.3 s, PostgreSQL 49.6 s and BloodTrail 5.4 s. [Section
17](#17-performance) has the details.

### 1.5 How to read this paper

[Section 2](#2-background) is a self-contained primer; readers who know BloodHound, DAWGS,
PostgreSQL's graph schema and CSR graph layouts can skim it. Sections 3 and 4 give the principles
and the overall architecture. Sections 5 to 14 follow the life of the system: how it plugs in, what
the replica looks like, how it is loaded, how reads are answered, how writes keep it current, and
how it survives restarts. Sections 15 to 19 cover memory, correctness, performance, deployment and
limitations. Each technical section ends with a short **Code** note naming the files and functions
it describes; [Appendix C](#appendix-c-code-map) maps the whole repository.

---

## 2. Background

This section introduces every idea the rest of the paper relies on.

### 2.1 BloodHound and attack graphs

An attacker who takes over one account in a Windows domain rarely gets what they want directly. They
chain small permissions together: the account is a member of a group, the group may administer a
server, a Domain Administrator is logged in to that server, so the attacker can steal that
administrator's credentials. Each link looks harmless; the chain is a compromise. BloodHound models
these links as a **graph**, and finding attack chains becomes **finding paths**.

**Nodes and edges.** A graph consists of *nodes* (the objects: users, computers, groups, domains,
group policies, organisational units, certificate templates, and their Entra ID equivalents) and
*edges*, also called relationships (the arrows between them). An edge `A → B` means "A has some
capability over B". Edges are directed: "Alice is a member of Admins" is not the same as "Admins is
a member of Alice".

**Kinds.** Every node and edge is labelled with a *kind*:

- Node kinds include `User`, `Computer`, `Group`, `Domain`, `GPO`, `OU`, `CertTemplate`, `AZUser`,
  `AZTenant`. A node can carry several kinds; every Active Directory node also carries the umbrella
  kind `Base`, and every Azure node carries `AZBase`.
- Edge kinds include `MemberOf`, `AdminTo`, `HasSession`, `GenericAll`, `WriteDacl`, `AddMember`,
  `CanRDP`, `DCSync`, `ADCSESC1`, `AZGlobalAdmin`. An edge has exactly one kind.

**Properties.** Nodes and edges also carry *properties*: named values such as `name`, `enabled`,
`lastlogon` or `operatingsystem`. The most important is **`objectid`**, the security identifier
(SID) or GUID that identifies the object. For example, a domain's *Domain Admins* group always has
an objectid ending in `-512`.

An **attack path** is a directed path through this graph: a sequence of nodes where each has an edge
to the next.

**How the graph is built and used.**

1. **Collection.** SharpHound (for on-premises Active Directory) and AzureHound (for Entra ID and
   Azure) gather data and write JSON files. **OpenGraph** extends BloodHound to other systems: an
   OpenGraph file declares its own node and edge kinds (the users, teams and repositories of a
   source-control organization, say), with properties whose values are text, numbers, booleans, or
   lists of one of those. An *extension schema*, registered with BloodHound separately, marks which
   of those edge kinds pathfinding may follow. A file can name a `metadata.source_kind`, which
   BloodHound registers and puts first on every node the upload writes. Edges may also start at
   Active Directory objects, so paths can cross from one system into the other.
2. **Ingest.** The operator uploads the files; BloodHound turns them into nodes and edges and writes
   them to the database. An OpenGraph edge names its endpoints by `objectid`, or by name or another
   property, which BloodHound first resolves to an `objectid`; an endpoint that does not exist yet
   is created as a *stub* node. "Clear database" can later remove the data of chosen source kinds,
   all *sourceless* data (nodes with no registered source kind), or the edges of chosen kinds.
3. **Analysis.** BloodHound derives additional edges from the collected ones, for example the
   certificate-abuse edges (the "ADCS ESC" family), `CanRDP` or `DCSync`. Its schema lists 31 such
   derived AD edge kinds. Analysis deletes and recomputes them every time it runs.
4. **Tagging.** High-value objects are tagged as "Tier Zero", historically through the value
   `admin_tier_0` in a `system_tags` property and in newer versions through a `Tag_Tier_Zero` kind.
5. **Questions.** Users explore the graph through:
   - **pathfinding**: pick a start and an end object and see every shortest path between them (for
     OpenGraph data, over the edge kinds an extension marks traversable);
   - **pre-built queries**: ready-made questions in the UI ("Shortest paths to Domain Admins",
     "Kerberoastable users with most admin privileges", ...) plus "selector" queries that locate
     well-known objects; BloodHound v9.10.1 ships the pre-built list in two variants, one per Tier
     Zero tagging scheme, so together with the selectors there are 228 active entries and 153
     distinct queries;
   - **entity panels**: click a node to see its members, controllers, sessions and so on;
   - **custom Cypher** typed by the user.

### 2.2 Four facts about the workload

Four properties of BloodHound's workload drive BloodTrail's design.

1. **Hub nodes.** *Domain Users* contains every user in a domain; *Everyone* and *Authenticated
   Users* are similar. One step from a hub reaches the whole domain.
2. **Wide edge alternations.** The shipped shortest-path queries follow an alternation of about
   sixty AD edge kinds at once, so almost every edge is traversable.
3. **Unbounded depth.** With one exception (an Azure role query written `*1..2`), every
   variable-length pattern the UI ships is written `*1..`, `*0..` or `*..`, meaning "any number of
   steps". In practice the only limits are `LIMIT 1000` and the backend's own bound: a 15-step
   depth cap in DAWGS v0.x, and in v1.0, which has no cap, a traversal budget.
4. **Read-mostly.** Data arrives in bursts (ingest followed by analysis). The rest of the time the
   graph is only read, interactively and by analysis itself.

### 2.3 Searching a graph

A **path** from A to B is a chain of edges leading from A to B; its **length** is its number of
edges. A **shortest path** has the minimum length, and there may be several; "all shortest paths"
means every path of that minimum length. BloodHound asks for shortest paths because they are the
most direct attacks, and because "all paths of any length" would usually be astronomically many.

**Breadth-first search (BFS)** finds shortest paths. Start at A and visit all its neighbours
(distance 1), then all their unvisited neighbours (distance 2), and so on, one ring at a time. The
set of nodes being expanded in a round is the **frontier**. The first time the search reaches B, it
has found the shortest distance, because nearer nodes are always explored before farther ones. To
list the paths themselves, the search records each node's distance from A; an edge `u → w` can be
part of a shortest path only if `w` is exactly one step farther from A than `u`.

**Bidirectional BFS** runs two searches at once: forward from A, and backward from B (following
edges against their direction). Each round, it grows whichever frontier is currently smaller. When
the two meet, the distance is known. Two small circles that meet in the middle usually cover far
fewer nodes than one large circle reaching across, so for a single start and end this is much
faster.

**Why hubs hurt.** A search that passes through *Domain Users* goes from a handful of frontier nodes
to every user in the domain in a single step. Any strategy that handles the frontier slowly, for
example by writing it into a table, pays for that step in full.

**Trails.** A **trail** is a path that never uses the same edge twice but may visit the same node
twice. DAWGS's variable-length patterns (below) match trails.

### 2.4 DAWGS: the layer between BloodHound and its database

BloodHound never talks to its graph database directly. It talks to **DAWGS** ("Database Abstraction
Wrapper for Graph Schemas", `github.com/specterops/dawgs`). DAWGS defines interfaces for every graph
operation, and a **driver** implements them for one particular database. DAWGS ships two drivers:
Neo4j (a dedicated graph database) and PostgreSQL.

| Interface | Important methods | Role |
|---|---|---|
| `graph.Database` | `ReadTransaction`, `WriteTransaction`, `BatchOperation`, `AssertSchema`, `SetDefaultGraph`, `Run`, `Close` | A connected backend |
| `graph.Transaction` | `Nodes()`, `Relationships()`, `Query(cypher, params)`, `Raw`, `CreateNode`, `UpdateNode`, `CreateRelationshipByIDs`, `UpdateRelationship`, `WithGraph`, `Commit` | One unit of work |
| `graph.Batch` | `CreateNode`, `DeleteNode`, `UpdateNodeBy`, `UpdateNodes`, `CreateRelationship`, `DeleteRelationship`, `UpdateRelationshipBy`, `Commit` | Bulk writes, used by ingest |
| `graph.NodeQuery`, `graph.RelationshipQuery` | `Filter`, `OrderBy`, `Limit`, `Count`, `First`, `Fetch`, `FetchIDs`, `FetchKinds`, `Update`, `Delete`, `Query`; relationships add `FetchTriples`, `FetchDirection`, `FetchAllShortestPaths` | The fluent **query builder** |

A driver registers under a name with `dawgs.Register(name, constructor)`, usually from an `init()`
function, and BloodHound opens one by name with `dawgs.Open`. BloodHound picks the name from its
configuration (`bhe_graph_driver`), unless a row in its `database_switch` table overrides it. This
registry is the door BloodTrail comes through: **BloodTrail is a third driver**.

**Two ways to ask a question.** BloodHound's program code usually builds questions with the query
builder: for example, "relationships of kind `MemberOf` whose end node has id 42, count them". Users
and the pre-built queries write **Cypher** text instead
([§2.6](#26-cypher-and-how-dawgs-translates-it)). Both routes produce the same thing. Cypher text is
first **parsed**, that is, turned from text into a tree-shaped data structure that represents the
query's meaning, called a **syntax tree** or AST. The query builder builds the same kind of tree
directly. The PostgreSQL driver then translates that tree into SQL. BloodTrail relies on this: it
can inspect the tree to understand any question, whichever way it was asked.

**Versions.** Each BloodHound release pins one DAWGS version in its `go.mod`: v9.6.0 pins v0.7.0
(its BloodTrail image carries v0.8.0, [§5.1](#51-the-patch)), v9.7.0 v0.8.0, v9.7.1 v0.8.1, v9.8.0
v0.9.0, v9.9.0 to v9.9.2 v0.9.3, v9.10.0 v1.0.0, v9.10.1 v1.0.2, and v9.11.0 and v9.11.2 v1.0.3.
DAWGS v1.0 changed what a number of Cypher constructs return, how deep a pattern may go and how
numbers are decoded ([§2.6](#26-cypher-and-how-dawgs-translates-it)), so BloodTrail reproduces two
rule sets, called **dialects**: `legacy` for v0.8.0 to v0.9.3 and `v1` for v1.0.0, v1.0.2 and
v1.0.3, chosen from the DAWGS version the binary links ([§5.2](#52-registration-and-open)). Where
DAWGS's behaviour differs between the two, this paper says which versions each behaviour applies to;
"v0.x" means the `legacy` versions and "v1.0" every `v1` version. v1.0.3 differs from v1.0.2 in one
thing, a shortest-path search with one end bound by an earlier `MATCH`
([§2.6](#26-cypher-and-how-dawgs-translates-it)), so what this paper says of v1.0.2 holds for v1.0.3
too.

### 2.5 The PostgreSQL backend

**Tables.** A relational database stores data in tables: columns are fields, rows are records, and
each row has an `id`. DAWGS's PostgreSQL driver stores a graph in two main tables:

```sql
create table node (id bigserial, graph_id integer, kind_ids smallint[], properties jsonb,
                   primary key (id, graph_id)) partition by list (graph_id);
create table edge (id bigserial, graph_id integer, start_id bigint, end_id bigint,
                   kind_id smallint, properties jsonb, primary key (id, graph_id),
                   unique (start_id, end_id, kind_id, graph_id)) partition by list (graph_id);
```

Kinds are stored as small integers: a node has an array of them (`kind_ids`), an edge exactly one
(`kind_id`). A third table, `kind`, maps the integers to names. `graph_id` allows several graphs in
one database, each stored in its own partition. The `unique` constraint on the edge table means that
there is at most one edge with a given (start, end, kind); BloodTrail uses that fact to identify
edges.

**JSON properties.** Properties are stored as **JSON**, a text format for key–value data such as
`{"name": "ALICE@CORP.LOCAL", "enabled": true, "admincount": 1}`. PostgreSQL's binary JSON type is
`jsonb`. Two facts about JSON matter throughout the paper:

- A key can be **absent** (the node has no `enabled` key at all) or **present with the value
  `null`**. PostgreSQL treats the two differently in some operations, so BloodTrail must too.
- Values have types: text, number, boolean (`true`/`false`), list, nested object.

PostgreSQL offers two ways to read a property. `properties -> 'k'` returns the value as `jsonb`,
keeping its type. `properties ->> 'k'` returns the value **as text**: the number `12345` becomes the
text `'12345'`, `true` becomes `'true'`, a list becomes its JSON text. A text value can then be
**cast** (converted) to another type, for example `(properties ->> 'k')::int8` to a 64-bit integer;
a cast of text that is not a valid number raises an error that aborts the whole query. Which of
these DAWGS uses for which Cypher operation turns out to matter a great deal
([§2.6](#26-cypher-and-how-dawgs-translates-it)).

**Indexes.** To find matching rows, a database either reads every row and tests it (a **scan**) or
uses an **index**: a separate sorted structure that leads straight to matching rows, like the index
at the back of a book. An index helps only with questions it was built for. The graph tables have
indexes for:

- nodes by kind (a GIN index on `kind_ids`);
- edges by kind, and edges by start node or end node combined with kind (B-tree indexes);
- rows by id.

For properties, BloodHound's graph schema declares a few indexes, which DAWGS creates when
BloodHound asserts its schema at startup: a unique index on `objectid`, text-search (trigram)
indexes on `name`, `system_tags` and `user_tags`, and ordinary indexes on `domainsid`, `tenantid`
and `environmentid`. Every other property has no index, including the ones BloodHound's queries test
most often (`enabled`, `hasspn`, `pwdneverexpires`, `operatingsystem`, the encryption-type lists).
And an index helps only when the question matches it: a sorted index on `objectid` cannot find
"objectids that *end* with `-512`", because sorting groups values by how they *start*. So most
property conditions are answered by scanning every node of the right kind.

**Transactions.** A **transaction** groups changes so that they happen all together or not at all.
The changes become visible to others only when the transaction **commits**; if something fails it
**rolls back** as though nothing happened. A statement run on its own commits immediately
(**autocommit**). A program keeps a small set of open connections to the database and lends them out
as needed: a **connection pool**. BloodHound writes through DAWGS in two ways: transactions for
individual changes, and **batches** for bulk ingest. DAWGS's PostgreSQL batch writes in chunks, each
of which commits on its own, so a failed batch may already have written part of its work.

### 2.6 Cypher, and how DAWGS translates it

**Cypher in brief.** Cypher describes a question as a picture of the pattern to find:

```cypher
MATCH (u:User)-[:MemberOf]->(g:Group)
WHERE g.objectid ENDS WITH '-512'
RETURN u
```

`(u:User)` is a node of kind `User`, named `u` within this query; `-[:MemberOf]->` is an edge of
kind `MemberOf` pointing right; `WHERE` adds conditions; `RETURN` says what to return. Other forms
used in this paper:

| Cypher | Meaning |
|---|---|
| `-[:MemberOf*1..3]->` | a chain of 1 to 3 `MemberOf` edges (a **variable-length** relationship) |
| `-[:MemberOf*1..]->` | a chain of any length |
| `-[:A\|B]->` | an edge of kind `A` or kind `B` |
| `p = (a)-[...]->(b)` | name the whole matched path `p`, so it can be returned |
| `shortestPath(...)`, `allShortestPaths(...)` | one shortest path for each start/end pair; or all shortest paths, which with several pairs can mean only those of the overall shortest length (below) |
| `OPTIONAL MATCH` | a pattern that may be missing; if it is, its variables are `null` |
| `WITH ...` | pass intermediate results to a second stage of the query |
| `COUNT(x)`, `COLLECT(x)` | count results, or gather them into a list |
| `DISTINCT`, `ORDER BY`, `SKIP`, `LIMIT` | remove duplicates, sort, skip, cap the number of results |
| `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `=~` | text matching; `=~` is a regular expression |
| `$name` | a parameter whose value is supplied separately from the query text |

**Three-valued logic.** A condition can be true, false, or *unknown* (`null`), for example when it
tests a missing property. `WHERE` keeps only rows whose condition is true, and `NOT unknown` is
still unknown.

**How DAWGS turns Cypher into SQL.** SQL is PostgreSQL's query language. The translation works as
follows.

- **Fixed-length patterns** such as `(a)-[:K]->(b)` become **joins**: SQL that combines rows of the
  node and edge tables where `edge.start_id = a.id` and `edge.end_id = b.id`.
- **Variable-length patterns** become a **recursive query** (`WITH RECURSIVE`): a query that
  repeatedly extends the rows it has by one more edge until no new rows appear. Each row carries the
  list of edge ids used so far, and an edge already in the list may not be used again, which is what
  gives trail semantics. Every extension copies that list, and the check scans it. In DAWGS v0.x a
  pattern with no upper bound is capped at **15** steps. v1.0 removes the cap: such a walk goes on
  until no row can be extended, and only a traversal budget stops it, with an error. A simplified
  sketch of the v0.x query:

  ```sql
  with recursive s(root_id, next_id, depth, path) as (
    select e.start_id, e.end_id, 1, array[e.id] from edge e where ...
    union all
    select s.root_id, e.end_id, s.depth + 1, s.path || e.id
    from s join edge e on e.start_id = s.next_id
    where s.depth < 15 and e.id != all(s.path))
  ```

- **`shortestPath`/`allShortestPaths`** cannot use a recursive query, because a recursive query
  cannot stop early once the target is found. DAWGS instead calls small programs stored inside
  PostgreSQL (PL/pgSQL functions) that run the search one ring at a time, writing each frontier into
  **temporary tables** that are discarded afterwards. A bidirectional variant expands the smaller
  side. The depth cap is again 15 in v0.x and absent in v1.0. If the query does not say `s <> t`
  and a node is both a start and an end of the search, with an admissible first step out of it,
  these functions raise an error (SQLSTATE `22023`, "shortest path endpoints must not resolve to
  the same node"). The check sits in the SQL of the first step, beside the starts' own conditions,
  and PostgreSQL may evaluate it before those conditions have narrowed the starts, so whether it
  fires can depend on the query plan PostgreSQL picks.

  These functions also decide what "shortest" means when a query has several start/end pairs at
  different distances. The `shortestPath` function keeps a separate search for each start, until
  that start has reached all of its ends or the depth cap, so it returns one shortest path for every
  connected pair, however long. That function is `unidirectional_sp_harness`, and its searches
  advance together, one ring at a time. Under a bare `LIMIT`, DAWGS v0.x (with its optimizer on, as
  BloodHound runs it) passes the limit into it (`path_limit`), and it stops at the first ring that
  fills it: the answer is every pair nearer than that ring, plus as many pairs of that ring as fit,
  which ones unspecified. That is why v0.x answers a `shortestPath` from every node under
  `LIMIT 1000` quickly. When both ends carry an equality, `IN` or `STARTS WITH` condition on a
  property or an id, v0.x lists the pairs instead (a pair filter, below) and calls
  `bidirectional_sp_harness`, which, given the limit, keeps every pair resolved in the ring that
  fills it and returns the first `path_limit` of them in order of start and end id, which can drop
  nearer pairs; that answer is held only to the `LIMIT` contract ([Section 19](#19-limitations)).
  v1.0 passes no limit to either: its function finds every pair first, and the `LIMIT` then keeps
  arbitrary rows. In DAWGS v0.x the `allShortestPaths` functions give one of two answers. Usually
  they search from all the starts at once and stop at the first ring in which any start reaches any
  end: the answer is every path of the query's **overall** shortest length, and a pair that lies
  farther apart contributes nothing. That search keeps no record of the nodes it has visited, so a
  path that leads back to a start which is also an end counts like any other. In some cases DAWGS
  instead lists the exact start/end pairs in advance (a **pair filter**) and calls the bidirectional
  function, which finishes each pair at its own distance and so returns **every pair's** shortest
  paths. It does this when it judges both endpoints selective enough, for example when both carry an
  equality, `IN` or `STARTS WITH` condition on a property or an id, or were bound by an earlier
  `MATCH`. The judgement is DAWGS's own heuristic: kind tests do not count, nor do a range such as
  `s.x > 5` or an `IS NOT NULL` test, and `NOT s.name = 'n3'` does not count where `s.name <> 'n3'`
  does. That is why BloodTrail reads the choice from the translation instead of predicting it
  ([§11.7](#117-executing-the-pattern)). The same pattern can therefore get either answer:
  `allShortestPaths((u:User)-[*1..]->(r:Repo))` with `WHERE r.objectid = 'X'` returns only the paths
  of the users nearest to the repository, while adding `AND u.objectid IN ['A', 'B']` returns the
  shortest paths of both listed users, each at its own length.

  **DAWGS v1.0** settles the choice: every `allShortestPaths` function it calls finishes each pair
  at its own distance. That includes `unidirectional_asp_harness`, which v1.0 still calls with the
  same name and the same arguments as v0.x for a bounded range (`*1..4`), but whose body now records
  each resolved pair and keeps searching instead of stopping at the first ring. For an unbounded
  range v1.0 calls `unidirectional_asp_harness_v2`. When both endpoints carry an equality or `IN`
  condition on a property or an id, v1.0.2 instead resolves the pairs first and runs
  `all_shortest_paths_dag_v2` once per pair, over a bounded range or not, in a `REPEATABLE READ`
  transaction of its own when the read has none. Over a bounded range with both sides bound in
  any other way (`STARTS WITH`, `s <> t`, endpoints bound by an earlier `MATCH`), v1.0.2 still
  calls the bidirectional function, as v1.0.0 does for every bounded range with both sides bound
  (except an id on each end, for which v1.0.0 calls `all_shortest_paths_dag`). That function, the
  same in both releases, loses an answer: when DAWGS searches from the pattern's end, every path
  of more than one hop comes back in the wrong order, the function that assembles it returns
  `NULL`, and the path is silently dropped.
  Two more changes matter. v1.0 opens an explicit read transaction below `REPEATABLE READ` as
  `READ ONLY`, where the shortest-path functions cannot create their temporary tables, so
  PostgreSQL refuses every `shortestPath` and `allShortestPaths` query there (SQLSTATE `25006`); a
  read with no isolation option, which is how BloodHound reads, opens no explicit transaction and is
  unaffected. And v1.0.2's `FetchAllShortestPaths` refuses a start that is also the end whether or
  not the node has an outgoing edge. v1.0.3 changes one thing more: a `shortestPath` or
  `allShortestPaths` with exactly one end bound by an earlier `MATCH`, which every version before it
  refused with an error (`42P01`), is answered. BloodTrail leaves that shape to PostgreSQL under
  every version ([§11.3](#113-what-the-planner-accepts)).
- **Property conditions** are mostly evaluated on the **text** form of the property. In DAWGS v0.x
  (v1.0's changes follow below), `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `=~`, `IN [...]`,
  `coalesce(...)`, `<`/`>` comparisons and arithmetic all read `properties ->> 'k'` and cast it to
  the type of the other operand when needed: `n.p IN [1, 2]` and `n.p + 1` cast the text to a
  64-bit integer, so the text `'5'` plus 1 is 6, and the text `'1.5'` is an error that aborts the
  whole query. Equality and inequality are type-aware only when written plainly: `n.p = 'text'` and
  `n.p <> 'text'` also check that the stored value is text, and `n.p = 5` or `n.p = true`, with the
  property on the left, compares `jsonb` values directly. Small changes of spelling change the SQL.
  With the number on the left (`5 = n.p`), DAWGS v0.x parses the property's text as JSON, so the
  text `'5'` equals 5 and the text `'abc'` is an error (v1.0 compares the stored `jsonb` value
  there); with the property in parentheses (`(n.p) = 5`), both compare text with a number, which
  PostgreSQL refuses to run.

  With a literal on the right, `STARTS WITH`, `ENDS WITH` and `CONTAINS` become SQL's `LIKE` pattern
  match: `n.objectid ENDS WITH '-512'` becomes `… LIKE '%-512'`. In a `LIKE` pattern, `_` stands for
  any one character and `%` for any run of characters. DAWGS v0.x escapes these characters in the
  literal only when the left side is a plain property; for any other left side, the literal goes in
  as written. So `coalesce(n.system_tags, '') CONTAINS 'admin_tier_0'`, a form BloodHound's
  pre-built queries use, also matches `admin-tier-0` (not under v1.0, below).

  The consequences are real: under DAWGS v0.x the number `12345` matches `STARTS WITH '12'`, and
  the text `"7"` satisfies `n.p > 5`. BloodTrail reproduces exactly this behaviour, not the textbook
  Cypher one, or declines the query ([§11.2](#112-matching-dawgss-semantics)).

  **DAWGS v1.0** no longer casts text for `<`, `<=`, `>` and `>=`. When either side is a property
  (in parentheses or not) or another `jsonb` value, it calls `cypher_compare(left, right)`, a
  PL/pgSQL function stored in PostgreSQL, on the stored JSON values: numbers compare by value (3
  equals 3.0), text compares byte by byte under the `"C"` collation, `false` sorts before `true`,
  and lists compare element by element, then by length. Values of different types, a JSON `null`,
  an object or an absent property give unknown, never an error. So the text `"7"` no longer
  satisfies `n.p > 5`, and `n.p < 'b'` and `n.p < n.q` get an answer. The comparison itself never
  fails the query, whatever the stored values; an operand still can (`cypher_size` raises an error
  for a number, so `n.p < size(n.q)` fails on one). A comparison between two plain numbers
  (`id(n) < 5`) is unchanged, and so are `IN`, arithmetic over a property (`n.p + 1` still casts
  its text), `ORDER BY` and `=` with a literal on the right (`n.p = 5`; the other changes to `=`
  follow).

  v1.0 also changes the text operators, `coalesce()`, equality between two properties and
  `size()`. `STARTS WITH`, `ENDS WITH`, `CONTAINS` and `=~` read a property or another `jsonb`
  value only behind a check that it is text (`jsonb_typeof(...) = 'string'`): a number, a boolean,
  a list, an object, a JSON `null` or an absent value gives unknown, never a match on its text, and
  `NOT` negates that plainly, so an absent `objectid` no longer satisfies
  `NOT n.objectid ENDS WITH '-512'`. Every literal on the right of `STARTS WITH`, `ENDS WITH` or
  `CONTAINS` has `_`, `%` and `\` escaped, whatever the left side, so
  `toLower(n.name) STARTS WITH 'a_b'` matches only the text `a_b`; a regular expression is passed
  as written.
  `coalesce()` works on the stored `jsonb` values, with no cast: `coalesce(n.x, 0) = 0` no longer
  matches the text `"0"`, and `coalesce(n.s, '') CONTAINS 'admin_tier_0'` no longer matches
  `admin-tier-0`. Two properties compared by `=` or `<>` each become `nullif(..., 'null')`, so a
  JSON `null` on either side gives unknown where v0.x compared it as a value. `size()` of a
  property is `cypher_size`, which answers unknown for a JSON `null` and a character count for
  text, where v0.x fails both. And `n IN []` for a node or relationship variable becomes an
  expression PostgreSQL cannot type (SQLSTATE `42P18`), where v0.x answered `false`.

**Collation.** Databases sort text according to rules called a **collation**: whether uppercase
sorts before lowercase, where accented letters go, and so on. The rules depend on the database's
locale configuration, and another program cannot reliably reproduce them. Any answer that depends on
text *ordering* must therefore come from PostgreSQL. DAWGS v1.0's ordered comparisons are the one
exception: they name the `"C"` collation, which orders text by its bytes, the same in every
database.

**Case mapping.** The same locale configuration decides what `toLower()` and `toUpper()` return:
DAWGS writes them as PostgreSQL's `lower()` and `upper()`, which map by the database's *ctype* and
locale provider. The `C` ctype maps only the ASCII letters. A Turkic locale lowers `I` to `ı` and
raises `i` to `İ`, even in otherwise ASCII text. ICU, and PostgreSQL 18's builtin
`PG_UNICODE_FAST`, apply full case mapping (`upper('ß')` is `SS`). A libc UTF-8 ctype such as
`en_US.utf8`, the default of the `postgres` images, maps character by character from the C
library's Unicode tables, which differ by version: glibc 2.36 (Debian bookworm) has Unicode 14.0,
glibc 2.41 (Debian trixie, under the `postgres:18` image BloodHound's compose file names) Unicode
16.0. Go's own tables differ by release too: Go 1.26 has Unicode 15.0, Go 1.27 Unicode 17.0.
Unicode adds case pairs in every version, some for characters that already existed (`ƛ` gained an
uppercase in 16.0). So the database, not the Cypher, decides these answers, and BloodTrail reads
which case it is in at startup ([§11.2](#112-matching-dawgss-semantics)).

### 2.7 Why path questions are slow in the database

**On PostgreSQL**, putting the previous subsections together:

- **Work happens one ring at a time, through SQL.** Each ring of a shortest-path search plans and
  runs SQL and materialises the frontier as rows of a temporary table. The bookkeeping costs far
  more than following the edges.
- **Hubs make rings enormous.** One step from *Domain Users*, the frontier is the whole domain.
- **Wide alternations filter little.** With about sixty admissible edge kinds, the kind filter
  rejects almost nothing.
- **Recursive queries copy paths.** The list of used edges is copied for every partial path at every
  step, and the no-repeat check scans it.
- **Go-side traversals issue one query per step.** BloodHound's analysis code uses a DAWGS traversal
  library that issues a database query for every path segment it expands.

In the benchmark in [Section 17](#17-performance), the shipped "Shortest paths to Azure
Subscriptions" takes 47 seconds on stock BloodHound v9.7.0 with PostgreSQL. On v9.11.2 it ends after
30 seconds with an error, at a DAWGS limit on the size of a search.

**On Neo4j** the reason is a different one. DAWGS hands the Cypher text to Neo4j, which plans and
runs it itself, and a single search is fast: Neo4j
[documents](https://neo4j.com/docs/cypher-manual/4.4/execution-plans/shortestpath-planning/) a
bidirectional breadth-first search for `shortestPath`. What is slow is the number of searches. A
shipped query such as "Shortest paths to Tier Zero / High Value targets" names a set of targets and
leaves the start open. In the benchmark, Neo4j 4.4.42 planned every `shortestPath` query BloodHound
v9.11.2 ships in the same way:

1. `CartesianProduct` pairs every possible start with every target. Neo4j's own
   [manual](https://neo4j.com/docs/cypher-manual/4.4/execution-plans/operators/) says this operator
   "generally exhibits bad performance and ought to be avoided if possible".
2. `ShortestPath` runs once for each pair.
3. `Limit` stops the query at the thousandth path.

On the benchmark graph the Tier Zero query has 996,594 starts and 141 targets, so up to 140 million
searches. The limit helps less than it seems to, because most pairs have no path. Of 1,500 random
pairs, 14 had one, and each of the others cost about 1.3 ms to rule out. How soon the thousandth
path turns up depends on the order in which the pairs are tried. BloodHound ships this query in two
versions with the same 141 targets. For one, the plan takes a target and tries every start, and it
was still running after 10 minutes. For the other it takes a start and tries every target, and it
finished in 145 seconds. BloodTrail does not pair them up: it searches from the 141 targets
backward, one level at a time ([§9.3](#93-the-search-strategies)).

With one named start and one named end, as on BloodHound's pathfinding page, there is a single pair,
and Neo4j answered in about 7 ms.

### 2.8 Data-structure toolbox

The rest of the paper uses the following ideas.

**Arrays and hash maps.** An *array* is a numbered row of boxes; reading box *n* is instant, and
reading boxes in order is the fastest thing a processor does, because memory is fetched in chunks
and the next chunk is predicted. A *hash map* (dictionary) maps arbitrary keys to values; each
lookup is fast but jumps to an unpredictable place in memory, and each entry costs more memory.
BloodTrail uses arrays wherever it can.

**Dense ids.** Database ids are large and full of gaps. BloodTrail renumbers nodes `0, 1, …, N−1`
with no gaps: these are *dense ids*. It assigns them in ascending database-id order, so within one
loaded copy, sorting by one sorts by the other. Any per-node fact can then live in box *n* of an
array; a single hash map translates an incoming database id to a dense id.

**Compressed sparse row (CSR).** CSR stores "who points to whom" in two arrays: `targets`, holding
every node's neighbours concatenated (node 0's first, then node 1's, and so on), and `offsets`,
where node *n*'s neighbours are `targets[offsets[n]]` up to, but not including,
`targets[offsets[n+1]]`. For example, if node 0 points to nodes 1 and 2 and node 1 points to 2:

```
offsets = [0, 2, 3, 3]
targets = [1, 2, 2]
```

Further arrays of the same length as `targets` hold one fact per edge, such as its kind or its
database id; each position is a *slot*. Walking a node's edges is two array reads and a short
contiguous scan. A second CSR built the other way round ("who points *to* each node") allows walking
edges backwards.

**Bitsets.** A *bitset* stores a set of nodes as one bit per node: bit *n* is 1 if node *n* is in
the set. A million nodes take 125 KB; membership is one bit test; intersection and union handle
64 nodes per machine instruction; and counting the members of a set is cheap.

**Binary search.** In a sorted array, a value can be found by repeatedly halving the range: about
20 steps for a million entries. BloodTrail's indexes are mostly sorted arrays searched this way.

**Immutability and layers.** Data that is never modified after creation is *immutable*; many threads
can read it at once without locks, because nothing can change under them. When data must change, the
change can be recorded as a separate *layer* on top of an immutable base ("the base says X, but this
layer says node 42 is now Y"). Readers look at the newest layer first. Adding a layer creates a new
*view*, while readers of the old view keep a consistent picture. Now and then the layers are merged
into a fresh base; this is *compaction*. Publishing a new view is a single **atomic pointer swap**:
a pointer that readers load without locking and that a writer replaces in one indivisible step.

**Caches and staleness.** A *cache* is a copy of data kept close to where it is used. Its danger is
*staleness*: the original changes and the copy does not. Most caches tolerate some staleness or
periodically discard themselves. BloodTrail is built never to be stale ([Section
12](#12-write-through)).

**A counter as proof.** If every change to a system increments a shared counter *before* it takes
effect, then a copy saved when the counter read 1000, checked against a counter now reading 1003, is
missing at most the three changes numbered 1001 to 1003. If each of those three can be accounted
for, the copy plus those changes is complete. BloodTrail uses this to decide whether a saved copy
can be trusted after a restart ([Section 13](#13-the-watermark)). It works only if every change goes
through the counter; [§13.5](#135-the-lineage) covers changes that do not.

**Go specifics.** BloodTrail is written in Go, like BloodHound. Go runs concurrent work in
lightweight threads called *goroutines*. Memory is reclaimed by a *garbage collector*, which by
default lets the heap grow to about twice the live data before collecting; the `GOMEMLIMIT` setting
tells it to collect harder near a given limit ([Section 15](#15-memory)). BloodHound has no plugin
mechanism (and Go's own plugin support requires building with exactly the same toolchain and
dependencies), so adding a driver to BloodHound means building a new BloodHound binary ([Section
5](#5-integration-with-bloodhound)).

---

## 3. Design principles

The project chose an in-process replica packaged as a DAWGS driver over the alternatives:

- tuning Neo4j;
- switching to plain PostgreSQL;
- running a separate graph server behind the Neo4j driver;
- writing a standalone tool.

The requirements were that *every* graph query should get faster, not only shortest paths; that
BloodHound's ingest, derived-edge analysis, tagging, UI and user model be kept, since
re-implementing the roughly 12,000 lines of AD analysis code alone would be a project of its own;
and that the result install onto existing deployments.

The implementation follows seven principles, visible throughout the code:

1. **PostgreSQL is the system of record.** The replica is a cache with a proof of freshness, never
   an independent store. Every write reaches PostgreSQL through the unmodified PostgreSQL driver.
2. **Decline over guess.** The engine answers a query only when its behaviour is pinned to what
   the PostgreSQL driver would return, with the few exceptions listed in
   [Section 19](#19-limitations). Anything uncertain is **declined**: passed, unchanged, to the
   PostgreSQL driver. A decline costs latency, never correctness. Recognizers and the Cypher planner
   are *default-deny*: they accept an explicit list of shapes and decline everything else.
3. **Never a partial answer.** Budgets on rows, work and memory never cut a result short; exceeding
   one declines the whole query.
4. **Fail closed, not empty.** A shortcut that proposes candidate rows may propose too many, since
   every row is re-checked, but never too few. An empty candidate set is a wrong answer, not a fast
   one. When a fact derived from partial information would gate behaviour, the engine declines.
5. **Match DAWGS's SQL, not the Cypher textbook.** Where DAWGS's translation differs from the Cypher
   specification, BloodTrail reproduces the SQL's behaviour exactly or declines the shape.
6. **Immutable views.** A query reads one immutable view from start to finish. Writes publish new
   views and never modify old ones, so readers never wait for writers and nothing is re-checked
   afterwards.
7. **Measured numbers.** Enforced performance thresholds in the benchmarks are derived from
   measurements (typically the measured worst case × about 1.75) and pinned by tests; several
   constants in the code carry the measurement that sized them in their comments.

---

## 4. Architecture overview

```mermaid
flowchart TB
    subgraph BH["BloodHound CE process (patched image)"]
        API["API, UI handlers, ingest, analysis, tagging"]
        SW["graph.DatabaseSwitch"]
        subgraph BT["bloodtrail.Driver"]
            RW["Read wrappers<br/>wrappedTransaction<br/>recordingNodeQuery / recordingRelationshipQuery"]
            WW["Write observers<br/>observingTransaction / observingBatch"]
            subgraph ENG["internal/engine"]
                SERVE["Serving paths<br/>traverse (shortest paths)<br/>serve_builder (query builder)<br/>interpret (Cypher)"]
                VIEW["Current View<br/>(atomic pointer)<br/>base Snapshot + Segments"]
                APPLY["Apply: read back, build Segment, publish"]
                BG["Background: boot load, fallback rebuild,<br/>compaction, snapshot file"]
            end
            PG["embedded *pg.Driver<br/>(stock DAWGS PostgreSQL driver)"]
        end
    end
    DB[("PostgreSQL<br/>node, edge, kind<br/>bloodtrail_watermark")]
    FILE[("Snapshot file<br/>graph-&lt;id&gt;.btsnap")]

    API --> SW --> BT
    RW -- "served" --> SERVE --> VIEW
    RW -- "declined" --> PG
    WW -- "every write" --> PG
    WW -- "after commit" --> APPLY --> VIEW
    APPLY -- "read back" --> DB
    PG --> DB
    BG --> VIEW
    BG <--> FILE
    BG -- "full load" --> DB
```

| Component | Location | Responsibility |
|---|---|---|
| Driver | [`driver.go`](driver.go), [`transaction.go`](transaction.go), [`node_query.go`](node_query.go), [`relationship_query.go`](relationship_query.go), [`write_observer.go`](write_observer.go), [`settings.go`](settings.go) | Registers `bloodtrail` with DAWGS, wraps the PostgreSQL driver, routes reads to the engine, observes writes |
| Snapshot | [`internal/engine/snapshot`](internal/engine/snapshot) | The replica's data structures: base `Snapshot`, `Segment` deltas, the `View` that combines them, read indexes, `Fold`, the file format |
| Engine | [`internal/engine`](internal/engine) | Engine state, loading, write-through `Apply`, read-back, watermark, boot, compaction, persistence, result building |
| Traverse | [`internal/engine/traverse`](internal/engine/traverse) | The shortest-path search engine |
| Recognize | [`internal/engine/recognize`](internal/engine/recognize) | Recognizes query-builder question shapes |
| Interpret | [`internal/engine/interpret`](internal/engine/interpret) | The Cypher planner, executor and expression evaluator |
| Installer | [`cmd/bloodtrail`](cmd/bloodtrail), [`internal/installer`](internal/installer) and helpers | Installs, verifies, reports on and rolls back BloodTrail in a Docker Compose deployment |

Once a replica has been loaded, the engine is in one of two states:

- **SERVING**: a current view exists, and reads are offered to the engine first;
- **FALLBACK**: every read goes to PostgreSQL while a background task reloads the replica.

Before the first load finishes, or with `BLOODTRAIL_ENGINE=off`, there is no view and every read
goes to PostgreSQL; so too with a DAWGS version the engine does not recognise, or one whose
behaviour its startup self-check rejects ([§5.2](#52-registration-and-open)). Reads never wait for
writes, and writes never wait for readers.

---

## 5. Integration with BloodHound

This section describes how BloodTrail becomes BloodHound's graph driver, and how its wrapper
decides, call by call, whether the engine is involved.

### 5.1 The patch

BloodHound has no way to load a driver at run time, so BloodTrail ships as a rebuilt BloodHound
image. The change to BloodHound's source is a small patch,
[`patches/bloodhound-driver.patch`](patches/bloodhound-driver.patch), with two changes, one in each
of two files:

1. **Driver selection** (`cmd/api/src/bootstrap/util.go`). BloodHound's `ConnectGraph` chooses a
   backend with a `switch` on the configured driver name. The patch adds one case, identical in
   shape to the existing PostgreSQL case:

   ```go
   case bloodtrail.DriverName:
       slog.InfoContext(ctx, "Connecting to graph using BloodTrail")
       connectionString = cfg.Database.PostgreSQLConnectionString()
       pool, err = dbpool.NewDawgsPool(cfg.Database)
       if err != nil { return nil, err }
   ```

   BloodHound then calls `dawgs.Open` with that connection pool and its configured per-query memory
   limit, and wraps the result in a `graph.DatabaseSwitch`, exactly as it does for PostgreSQL.
   BloodHound v9.10.1 also passes its traversal limits, by default 5,000,000 states and 2 GiB,
   which DAWGS v1.0.2 takes as `dawgs.Config.TraversalStateLimit` and `TraversalByteLimit`
   ([Section 19](#19-limitations)); v9.10.0's DAWGS v1.0.0 has no such fields.

2. **A PostgreSQL check in a migration** (`cmd/api/src/migrations/manifest.go`). One of BloodHound's
   own graph migrations, `Version_852_Migration`, only runs "if the graph is on PostgreSQL", which
   it tests with `pg.IsPostgreSQLGraph(db)`. That test checks for the concrete `*pg.Driver` type.
   BloodTrail's driver *contains* a `*pg.Driver` but is a different type, so without the patch the
   migration would be recorded as done without having run. The patch extends the test to
   `pg.IsPostgreSQLGraph(db) || graph.IsDriver[*bloodtrail.Driver](db)`. The migration only runs on
   graphs whose stored migration version is older than 8.5.2, so an ordinary install never exercises
   it.

The build script, [`build/build-image.sh`](build/build-image.sh), clones BloodHound at a release
tag, applies the patch, copies BloodTrail's driver package and `internal/engine` into
`packages/go/bloodtrail` (without test files), points BloodHound's `go.mod` at it with
`go mod edit`, and builds with BloodHound's own Dockerfile ([Section 18](#18-deployment)). Editing
`go.mod` from the script, rather than in the patch, means upstream dependency bumps never conflict
with the patch. The edit is not free of side effects: Go's module resolution takes the higher of
the DAWGS version BloodHound pins and the one BloodTrail needs, so an image can carry a newer DAWGS
than the stock release (v9.6.0 pins v0.7.0, and its image carries v0.8.0: the engine does not
compile against v0.7.0). The script therefore checks the DAWGS version each image resolves
([§18.1](#181-the-image)).

### 5.2 Registration and `Open`

The driver registers itself under the name `bloodtrail` when the program starts:

```go
const DriverName = "bloodtrail"
func init() { dawgs.Register(DriverName, Open) }
```

`Open` ([`driver.go`](driver.go)) then:

1. parses the `BLOODTRAIL_*` environment variables (`SettingsFromEnv` in
   [`settings.go`](settings.go)); a malformed value fails startup with an error naming the variable;
2. requires BloodHound's connection pool (`dawgs.Config.Pool`);
3. opens the stock PostgreSQL driver with the **same** configuration, `dawgs.Open(ctx, "pg", cfg)`,
   traversal limits included, so under DAWGS v1.0.2 PostgreSQL applies BloodHound's limits exactly
   as it would without BloodTrail; the engine itself never reads them
   ([Section 19](#19-limitations));
4. creates the engine (`engine.New`), handing it that driver (for loading) and the raw pool (for its
   own queries). The engine creates two small pools of its own. One is for the write path
   (`writePathPool` in [`writepool.go`](internal/engine/writepool.go)): two connections, made from
   BloodHound's pool configuration without DAWGS's connection hooks and with statements sent
   unnamed, so PostgreSQL never settles on a generic plan for them ([§12.3](#123-reading-back)),
   opened on the first write and closed at shutdown after the snapshot file is saved, so that a
   write's counter increment and its read-back never need a second connection from BloodHound's pool
   while the write holds one ([§12.3](#123-reading-back), [§13.1](#131-the-counter)). The other is
   for served reads (`serveReadPool` in [`servepool.go`](internal/engine/servepool.go)): four
   connections, made from the same configuration with DAWGS's connection setup kept, so that
   properties decode exactly as in DAWGS's own reads, and with statements sent unnamed too, opened
   on the first served read that reads PostgreSQL and closed at shutdown, so that a served read
   never needs a second connection from BloodHound's pool while its read transaction holds one
   ([§8.4](#84-completing-the-answer)). A pool that cannot be created at all is logged once at Warn
   and its statements fall back to BloodHound's pool, still sent unnamed, which is correct but
   restores that wait, so the log line is the only warning an operator gets. One more connection of
   its own, made from the same configuration, holds the PostgreSQL snapshot of the engine's current
   clean point ([§8.4](#84-completing-the-answer)); it is made at the start of any `Apply` that
   finds none open, outside `applyMu`, and is closed at shutdown. The engine is also told
   whose answers to reproduce: `Config.Dialect` is the dialect of the DAWGS version the binary links
   (`dialect.Linked` in [`dialect.go`](internal/engine/dialect/dialect.go), read from the build
   information). A test binary built by Go 1.26 lists no modules there, so when the build
   information names no DAWGS the version comes instead from the source path the binary records for
   a DAWGS function, `.../github.com/specterops/dawgs@<version>/...` in the module cache and under
   `-trimpath` alike (`SourcePathDawgsVersion`); a DAWGS replaced by a local directory, or vendored,
   has no version in that path either, so it stays unknown. A version missing from the dialect table
   turns the engine off, exactly as `BLOODTRAIL_ENGINE=off` does: no replica is loaded and every
   query goes to PostgreSQL. With the engine configured on, `Open` logs `dawgs version not
   recognised, engine disabled` at Error, naming the version. A known version is confirmed later,
   against the behaviour itself, by the startup self-check, which the engine runs before its first
   load (below);
5. calls `engine.Start` with a background context, because the boot goroutine must outlive `Open`.
   `Start` synchronously sweeps stale snapshot temp files, creates the watermark table if it is
   missing and gives it its `lineage` column if that is missing ([Section 13](#13-the-watermark)).
   With the engine on and a snapshot directory configured, it then records where the watermark
   counter and the node and edge id sequences stand, before `Open` has returned a driver anything
   could write through ([§13.6](#136-rows-inserted-behind-the-counter)). Finally it starts the boot
   load in the background ([Section 14](#14-compaction-the-snapshot-file-and-boot));
6. logs `BloodTrail driver active`, which the installer waits for to confirm the new image runs
   (unless the log level hides it, [§18.3](#183-the-installer)).
   Its `mode=engine` comes before the startup self-check has run, so a dialect the check later
   rejects shows only in the Error line below.

The startup self-check (`CheckDialect` in [`dialect_check.go`](internal/engine/dialect_check.go))
is a property of the engine's state, not of where it runs: no snapshot is published unless the
dialect is confirmed. Both load paths, the PostgreSQL rebuild (`rebuildOnce`) and the snapshot file
(`tryLoadSnapshotFile`), call `confirmDialect` before they load, whoever calls them: the boot
goroutine, which calls it right after the default graph exists ([§14.3](#143-boot)), the fallback
recovery, or `RebuildNow`. The verdict is decided once: pending, then confirmed or rejected for the
rest of the process. It waits while the default graph is unresolved, because DAWGS v1.0's `tx.Raw`
first loads the kind table while its kind cache is empty, and BloodHound creates that table only
after `Open` returns; that is also why the check cannot run in `Open`. A check cut short by its
context decides nothing, so the next load runs it again, and an Unknown dialect is rejected
without probing.

The check is one read transaction on BloodHound's pool (under DAWGS v1.0 also a read of the kind
table when the driver's kind cache is still empty) and two translations. The two value probes read
constants with `tx.Raw` in that transaction of the stock driver, so they pass through the
connection's JSON codecs and DAWGS's result decoding exactly as a query the engine is compared
against does. The two translation probes ask DAWGS's translator, as the translate gate does
([§11.10](#1110-the-translate-gate)), which SQL functions a query calls:

| Probe | v0.x (`legacy`) | v1.0 (`v1`) |
|---|---|---|
| `'5'::jsonb` read back | `float64` | `int64` (v1.0's codecs keep integers) |
| `'"[1]"'::jsonb` read back | `[]any{float64(1)}` (the string decoded a second time) | the string `"[1]"` |
| `MATCH (n) WHERE n.x < 5 RETURN n` translated | no `cypher_compare` call | a `cypher_compare` call |
| `MATCH p = allShortestPaths((a)-[*1..]->(b)) RETURN p` translated | `unidirectional_asp_harness` | `unidirectional_asp_harness_v2` |

Any mismatch -- a probe that ran and saw the other rule set's behaviour, or neither's -- is logged
as `dawgs behaviour does not match the expected rules, engine disabled` at Error, with every
mismatch, and turns the engine off for the rest of the process: it never loads, every query declines
with `dialect` and goes to PostgreSQL, writes are not applied, and nothing is rebuilt or compacted;
a recovery loop that finds the dialect rejected stops. So does a probe error no later run can get
past: a value probe's result of the wrong shape, a translation that fails, a closed pool, and any
error PostgreSQL answers with other than those below, such as an undefined function (SQLSTATE 42883)
or a character the database's encoding cannot hold (22P05). A probe that cannot reach PostgreSQL,
whose deadline passes, or that PostgreSQL answers with an error that can clear -- SQLSTATE class 08
(connection exception), 53 (insufficient resources), 57 (operator intervention: an administrator's
shutdown, a cancelled statement, a server starting up) or 58 (system error), or a serialization
failure or deadlock (40001, 40P01) -- says nothing about the dialect (a connection refused or reset,
a pool BloodHound saturated at startup, a restarting PostgreSQL; `transientProbeError`), so a run of
the check whose only failures are of that kind is no verdict: it logs `dawgs self-check could not
run, will retry` at Warn, and the boot goroutine runs the check again on the doubling backoff its
loads use, 100 ms up to 30 s (the fallback recovery retries on its own). The tenth such run
(`dialectCheckAttempts`) rejects the dialect as a mismatch would: about 50 s of waiting in all, plus
the runs themselves, their probes each bounded at 30 s (`dialectCheckTimeout`). The run whose probes
confirm the dialect also runs the case-mapping check before it stores the verdict, bounded at
another 30 s (`caseMappingCheckTimeout`, [§11.2](#112-matching-dawgss-semantics)), so another
caller waits at most 60 s for a running check. A case-mapping check that fails in a way that can
clear, as above, makes the run one to retry in the same way, except that on the last attempt it
confirms the dialect with case mapping left to PostgreSQL; any other failure leaves case mapping to
PostgreSQL at once. `Config.Dialect` keeps its value; the engine only adds its verdict
(`dialectState`, read through `confirmDialect` and `dialectOff`). The probes tell the two rule sets
apart, so a table row that names the wrong one of the two (`legacy` for a v1.0 release, or `v1` for
a v0.x one) costs speed, never a wrong answer. They look at only a few behaviours, though: that a
version mapped to a rule set, a future one included, behaves as that rule set says everywhere else
is backed by the suites, which run against every listed version ([§18.1](#181-the-image),
[`build/README.md`](build/README.md)), not by this check.

### 5.3 The wrapper

```go
type Driver struct {
    *pg.Driver                      // the stock DAWGS PostgreSQL driver, embedded
    settings              Settings
    engine                *engine.Engine
    graphQueryMemoryLimit size.Size // what the PostgreSQL driver's transactions report
    // plus test-only overrides of the pg backend and of the serving engine
}
```

Go's *embedding* makes every method of the PostgreSQL driver available on `*bloodtrail.Driver`
unchanged: `AssertSchema`, `FetchKinds`, `OptimizeStorage`, `KindMapper` and the rest pass straight
through. BloodTrail overrides ten methods:

| Method | Why it is overridden |
|---|---|
| `ReadTransaction` | Wraps each transaction so reads can be answered from memory, and opens PostgreSQL's only when a read needs it ([§5.4](#54-the-read-side)) |
| `WriteTransaction`, `BatchOperation` | Wrap the transaction or batch in an *observer* that records what each write touched, then call `engine.Apply` ([§5.5](#55-the-write-side)) |
| `Close` | Stops the engine and saves the snapshot file, then closes the engine's two pools, the connection that holds a clean point's snapshot ([§8.4](#84-completing-the-answer)), and PostgreSQL |
| `Run`, `WipeGraph`, `SetDefaultGraph`, `DeleteNodesByKinds`, `DeleteRelationshipsByKinds` | These change the graph (or, for `SetDefaultGraph`, which graph the replica mirrors), but inside the PostgreSQL driver they work through its own internal methods or a raw connection, which would bypass the overrides above |
| `RefreshKinds` | BloodHound calls it after changing rows of the `kind` table itself, whose names the replica holds too |

`SetDefaultGraph` writes nothing to PostgreSQL, and every supported DAWGS version records a
driver's default graph once and ignores a later one; no replica is loaded before the first one is
set. So a successful call either names the first default graph or leaves the one there was in
place, and the override settles it as a write with no effect when the default graph afterwards is
that one and any published view was loaded from it (`defaultGraphKept`,
`Engine.ViewGraphMatches`). That matters at startup: BloodHound with its migrations disabled names
its default graph this way at every start instead of asserting the schema, and when the override
recorded a fallback for it, the startup refused its snapshot file and rebuilt the replica every
time ([§14.3](#143-boot)). A call that did change the default graph, which only a DAWGS honouring a
second call could make, still records a fallback. For the same reason `AssertSchema`, which also
names a default graph, is left alone: it sets the default graph only the first time, before any
replica is loaded (`TestAssertSchemaCannotRetargetTheDefaultGraph`,
`TestSetDefaultGraphCannotRetargetTheDefaultGraph`).

`RefreshKinds` first reloads the PostgreSQL driver's kind cache and returns that call's own error
unchanged. Either way the engine then compares the kinds its view names with PostgreSQL's `kind`
table (`Engine.CheckKinds`). DAWGS only adds rows to that table, but BloodHound can rename or delete
one on a connection of its own: renaming an asset group tag, which it refuses for its two built-in
ones, renames the kind `Tag_<name>` that the tag's members carry. No graph row changes, so no
counter moves and nothing else would tell the replica, which would go on answering to the old name.
A kind the view names that has another name in PostgreSQL, or is gone, switches the engine to
FALLBACK before `RefreshKinds` returns, and so does a comparison that fails; the reload brings the
new names. The view is taken first and the table read afterwards: a view only names kinds whose rows
had committed, so a difference is a real change, while a row only PostgreSQL has is a kind added
since. That is the common case, since BloodHound calls `RefreshKinds` after every registration,
during ingest too, and it costs one query. The query runs on the serving path's pool and does not
depend on the caller's context, because the change has committed whether or not the caller is still
there. While nothing is served there is nothing to compare, but a load may already have read the
`kind` table: so every load notes how often `RefreshKinds` had been called when it began, and one
during which it was called again makes the same comparison once it is adopted (`recheckKinds`).

The row with `Run` needs one more word of explanation. Go embedding has no "virtual dispatch": when
the embedded PostgreSQL driver's `Run` calls its own `WriteTransaction`, it calls the PostgreSQL
version, not BloodTrail's. And BloodHound finds `WipeGraph` and the two delete-by-kind methods
through `graph.AsDriver[...]`, which unwraps the `DatabaseSwitch` and type-asserts the concrete
driver, so the assertion lands on `*bloodtrail.Driver` and the methods must be defined there.

### 5.4 The read side

`Driver.ReadTransaction` hands BloodHound's code a `wrappedTransaction`
([`transaction.go`](transaction.go)) that stands for the PostgreSQL read transaction, which it opens
only when a call first needs it (**Opening PostgreSQL only when needed**, below). The wrapper
carries the engine, the caller's context, a `declined` flag, a record of any writes made through
it, and whether the read is autocommit or `REPEATABLE READ` or stronger (**Isolation**, below).

**What it intercepts.**

- **`Query(cypher, params)`** is offered to `engine.TryCypher` ([Section
  11](#11-the-cypher-interpreter)). If the engine declines, the text goes to PostgreSQL's `Query`
  exactly as it would have without BloodTrail.
- **`Nodes()`** returns a `recordingNodeQuery` ([`node_query.go`](node_query.go)), which records
  every `Filter` criterion and offers `Count`, `FetchIDs` and `FetchKinds` to the engine ([Section
  10](#10-query-builder-serving)). `OrderBy`, `Offset`, `Limit`, `Query`, `Fetch` and `First`
  *taint* the builder: a tainted builder is never answered from memory, because those calls change
  the answer in ways the engine does not implement. DAWGS's builder keeps what a call applies to
  it, so a later call on the same builder carries it: `First` runs with a `LIMIT 1` that stays,
  and `Query` and `Fetch` leave their final criteria (a skip, a limit, an order) behind. `First`
  and `Fetch`, which return full entities with properties, always go to PostgreSQL.
- **`Relationships()`** returns a `recordingRelationshipQuery`
  ([`relationship_query.go`](relationship_query.go)), which additionally intercepts
  `FetchAllShortestPaths` ([Section 9](#9-the-shortest-path-engine)), `FetchTriples`, and a few
  recognised row projections through `Query`. `Offset`, `Limit` and `First` taint it, and so does
  every `Query` once its own chance to be served is over, whether it was or not; `Fetch` applies
  only a projection and does not. An `OrderBy` on the edge id, ascending, is recognised rather than
  tainting, because it is the paging order DAWGS's own traversal library uses.
- **`WithGraph(g)`** switches the transaction to another graph. The engine only replicates the
  default graph, so from then on the wrapper *declines* everything. It marks both the new wrapper
  and the old one, because DAWGS's PostgreSQL transaction changes itself and returns itself.

Every engine entry point returns `(result, served bool)`. `served == false` means "call PostgreSQL
instead", and the wrapper does exactly that; the engine never returns an error for a query it chose
not to serve.

**Opening PostgreSQL only when needed.** The wrapper calls the PostgreSQL driver's `ReadTransaction`
only when something first needs PostgreSQL: a query the engine declines, a write, `Raw`, a builder
call it does not serve (`First`, say), `Commit` or `WithGraph` (`pgRead` in
[`pg_read.go`](pg_read.go)). A read the engine answers whole never opens one, and pays nothing DAWGS
does per transaction. (It can still read PostgreSQL for a round trip of the engine's own, such as
fetching edge properties, on a small pool of its own, [§8.4](#84-completing-the-answer). And a
served shortest-path request whose endpoint is given by criteria the engine cannot resolve from
memory looks that endpoint up through the caller's read transaction, which opens it.) What DAWGS
does per transaction is costly under DAWGS v1.0.2 when its traversal limits are configured, as
BloodHound v9.10.1 configures them: for an autocommit read, which is how BloodHound reads, it reads
both settings and sets them on the session before running the callback, and restores them
afterwards, three round trips on every read. `BenchmarkServedReadTransaction` (an Apple M3 Pro
against a local PostgreSQL 18, medians of ten) measured a read that runs nothing at 0.11 µs under
v1.0.2 with BloodHound's limits, the same as under v0.9.3, where opening PostgreSQL's transaction
first had cost about 540 µs under v1.0.2 and 0.6 µs under v0.9.3. A read that runs one served
builder count took 0.43 µs and 0.42 µs.

DAWGS's `ReadTransaction` runs its callback inside the call, so the wrapper starts it on a
goroutine of its own when a call first needs PostgreSQL. DAWGS's callback hands its transaction
over and waits, while BloodHound's code keeps running on its own goroutine, where every call needing
PostgreSQL then uses that transaction. When BloodHound's code returns, its result is what DAWGS's
callback returns, so DAWGS commits or rolls back exactly as before, and `ReadTransaction` returns
what DAWGS's did; if nothing needed PostgreSQL, it returns what BloodHound's code did. So every
PostgreSQL statement of one read still runs on one transaction, and DAWGS v1.0's rule of one open
compact-search result per transaction holds as before. Should DAWGS ever invoke its callback again,
BloodHound's code runs again on the new transaction, through a fresh wrapper. Nothing outlives the
call: on every way out, a panic included, the wrapper waits for DAWGS's `ReadTransaction` to
return.

Three details keep the lazy transaction invisible. A builder query made before PostgreSQL is open
records its `Filter`, `Filterf`, `OrderBy`, `Offset` and `Limit` calls and replays them onto DAWGS's
own builder when a call first needs it. DAWGS's builder takes what it is given at the call:
`Filterf` calls its provider then, once, and every criterion is deep-copied. Every recording builder
does the same when each call is made (`snapshotCriteria`), before PostgreSQL is open or after, and
hands DAWGS those values, at the call or at the replay, and the engine is offered the same ones, so
PostgreSQL runs the query as the caller built it, whatever the caller changes afterwards, and the
engine and PostgreSQL never answer two different questions. `GraphQueryMemoryLimit`, which the
shortest-path engine reads for every query it serves, answers from the driver's configuration (the
value DAWGS's transactions report) until a transaction is open. And if DAWGS cannot open a
transaction (no connection, or options it cannot use, say), every call that needs PostgreSQL returns
its error, and so does `ReadTransaction`, just as when DAWGS opened first; so does a context already
done when a call first needs PostgreSQL.

Until it is open, the transaction each wrapper embeds is nil, so the wrapper and the recording
builders declare every method of DAWGS's transaction and builder interfaces themselves, and none is
promoted from the embedded interface; a test reads the method sets
(`TestWrappersOverrideEveryMethod`), so a DAWGS release that adds a method fails it when it is
vetted. Like DAWGS's own transactions, a wrapper is meant for one goroutine at a time. Reads served
from memory never wrote it, though, so the transaction a decline opens is bound to the wrapper, and
read back, only under the call's lock (`pgTx`, `bound`): a wrapper that goroutines share for reads
adds no race of its own, as before the transaction was opened lazily.

**Context.** Engine-served reads run under the context BloodHound passed to `ReadTransaction`. In
production that context comes from BloodHound's `DatabaseSwitch` and is cancelled with the request,
so a cancelled request also cancels the engine's own PostgreSQL round trips (such as fetching edge
properties). Every served read honours it too. The Cypher interpreter declines a request whose
context is already done, and a request cancelled while it runs stops at the interpreter's next work
check, at most 1,024 units of work later ([§11.9](#119-budgets)). Every builder entry point and the
shortest-path pipeline decline a done context on entry. A request cancelled after that stops at the
next check of whatever was running: the shortest-path search's own
([§9.4](#94-limits-and-engineering-details)), `channels.Submit` for a cursor-returning builder read,
and a 1,024-row check inside the builder's row projections, whose rows are produced as the caller
reads them. Either way the query goes to PostgreSQL, which returns the context's own error. A
served result the caller is already reading, a Cypher answer or a row projection, checks the
context every 1,024 rows too, and stops with its error; like PostgreSQL's, it returns no row once
it has returned none, or once the caller has closed it. The one
case nothing reports is a cancellation that arrives when fewer rows than those cadences are left to
deliver, which is also when PostgreSQL has already sent them. A request whose context is already
done when PostgreSQL is first needed gets the context's own error from that call, and PostgreSQL's
transaction is never opened.

**Isolation.** `ReadTransaction` applies its options to a fresh PostgreSQL driver configuration, as
the driver itself does, and records whether they leave the read with no isolation level
(autocommit, which is how BloodHound reads) or at `REPEATABLE READ` or `SERIALIZABLE` and not
`READ ONLY` (`readIsolationStable`, `wrappedTransaction.StableOrAutocommit`); an option that fails
or replaces the configuration counts as neither. Under DAWGS v1.0, an explicit transaction at a
lower level is `READ ONLY`, as is one at those two levels set by an option that keeps the read's
`READ ONLY` access mode, and PostgreSQL refuses every shortest-path query in a `READ ONLY`
transaction ([§2.6](#26-cypher-and-how-dawgs-translates-it)), so the engine declines those queries
there (`shortest_semantics`) and the caller gets PostgreSQL's error. Under v0.x the isolation
level does not matter.

**Writes made through a read transaction.** DAWGS's PostgreSQL `ReadTransaction` does not actually
open a database transaction: it runs each statement on its own, committing immediately. (DAWGS v1.0
opens one, and commits it at the end, when an option sets an isolation level; BloodHound's reads set
none, and the wrapper treats a write the same way in either case. v1.0.2 also runs each query it
sends to `all_shortest_paths_dag_v2` from an autocommit read in a `REPEATABLE READ` transaction of
its own, [§2.6](#26-cypher-and-how-dawgs-translates-it).) So a write
issued inside a "read" transaction (a `CreateNode`, an `UpdateNode`, a relationship create or
update, a `Raw` statement, a Cypher query that changes data, a builder `Update`/`Delete`, or a
builder `Query` (or a node builder's `Fetch`) handed an updating clause, such as a delete, in its
final criteria) is durable the moment it runs. The wrapper therefore notes each such write before it
runs: it records a fallback reason and, at the first such write, increments the watermark counter
([Section 13](#13-the-watermark)). When the read transaction ends, whatever it returned, and once
DAWGS has closed its transaction, the engine applies that record, which switches it to FALLBACK and
rebuilds the replica ([§12.5](#125-fallback)). From the first such write on, nothing else in that
read transaction is answered from memory. BloodHound's Cypher endpoint sends data-changing queries
through write transactions, so in ordinary use this is a safety net.

**Consistency.** Because DAWGS's PostgreSQL read transaction is a sequence of independent
statements, PostgreSQL itself gives no single consistent snapshot across the statements of one "read
transaction". BloodTrail likewise takes the current view per call, not per transaction: two reads in
one read transaction may see two views if a write lands in between. Under DAWGS v1.0 a read given
`REPEATABLE READ` or `SERIALIZABLE` does run in one PostgreSQL transaction, with one snapshot for
all its statements, while BloodTrail still takes its view per call, so two served reads in such a
transaction can see two views where PostgreSQL would show one. BloodHound's reads set no isolation
level.

### 5.5 The write side

`WriteTransaction` and `BatchOperation` wrap the PostgreSQL transaction or batch in an
`observingTransaction` or `observingBatch` ([`write_observer.go`](write_observer.go)). An observer
forwards every call to PostgreSQL unchanged, and additionally records in a per-write `WriteScope`
**what the call touched** ([§12.2](#122-what-the-observers-record)). Before the first change of each
transaction or batch, it increments the watermark counter (`ensureBumped`, [Section
13](#13-the-watermark)).

The observers wrap the raw PostgreSQL transaction, never a `wrappedTransaction`, so **nothing read
inside a write transaction is ever answered from memory**. A transaction must be able to read its
own uncommitted changes, and only PostgreSQL has them.

Under DAWGS v1.0 each statement that inserts, updates or deletes rows of the `node` or `edge` table
also updates the row of every graph it touched in `graph_traversal_epoch` (statement triggers in
v1.0's schema), and that row stays locked until the transaction commits; a `TRUNCATE` of either
table, which `WipeGraph` issues, updates every graph's row. Writers on one graph therefore wait for
each other (writers on every graph, while a wipe's transaction is open), and a write on another
connection, made while a transaction that has already written to the same graph is still open,
waits for that commit: in stock BloodHound as with BloodTrail, since the observers forward every
write unchanged. DAWGS v0.x has no such row.

Query builders and `WithGraph` children handed out by an observer do not hold their own copy of the
write scope; they hold a pointer to the *root* observer's scope field. When code calls `Commit` in
the middle of a transaction or batch and the commit succeeds, the observer applies the scope so far
and replaces the root's field with a fresh scope, and every child sees the replacement, so no write
recorded after a mid-way commit is lost. A batch `Commit` that fails applies nothing and keeps the
scope: DAWGS's batch keeps the buffers that failed to flush and writes them at its final commit, so
their keys must still be recorded when the batch's last apply reads them back. (A transaction
`Commit` that fails, or panics, has an unknown outcome; it records a fallback and applies.)

After PostgreSQL commits, the driver calls `engine.Apply` with the scope; `Apply` brings the replica
up to date before `WriteTransaction` returns to BloodHound ([Section 12](#12-write-through)). What
happens when something fails depends on whether the failed write might have reached the database:

| Call | Error treated as "nothing happened" (no apply) | Error treated as "it may have landed" (fallback and rebuild) |
|---|---|---|
| `WriteTransaction` | The code inside returned an error, so PostgreSQL rolled back; or the final COMMIT failed for a transaction that wrote nothing | The code inside succeeded and wrote (or incremented the counter for a write), but the final COMMIT failed: the outcome is unknown |
| `BatchOperation` | — (always applied: DAWGS's batch commits in chunks, so earlier chunks may be durable, and read-back reads whatever was committed, once PostgreSQL has finished with the batch; the error is recorded on the scope all the same, for the one key shape whose meaning depends on it, [§12.2](#122-what-the-observers-record)) | — |
| `Run`, `WipeGraph` | Any error before the commit step (connection, BEGIN, the statement, the truncate) | An error from the COMMIT itself |
| `DeleteNodesByKinds`, `DeleteRelationshipsByKinds` | A connection error, or the delete's own up-front refusal of an unknown kind to exclude | Anything else: these deletes run as a single auto-committed statement, and an error can be reported after the delete has already taken effect |
| `SetDefaultGraph` | Every error (it cannot have written anything), and a success that kept the default graph while any published view was loaded from it ([§5.3](#53-the-wrapper)) | A success that changed the default graph, or kept one that a published view was not loaded from |

"Nothing happened" still settles the watermark bookkeeping (`ResolveAbandonedWrite`, [Section
13](#13-the-watermark)). "It may have landed" records a fallback, so the engine rebuilds and learns
the truth from PostgreSQL.

Neither a rebuild nor a batch's read-back is right, though, while the write may *still* land. An
error that is not PostgreSQL's own answer -- the context was cancelled, the connection was lost --
only says that the client gave up; PostgreSQL may be running the statement, and may commit it later.
So the driver also marks a write that ended this way (`noteWriteOutcome`,
[`write_outcome.go`](write_outcome.go)), and `Apply` waits for PostgreSQL to finish with it before
anything is read ([§12.6](#126-a-failed-write-postgresql-is-still-running)).

A panic in the code run inside `WriteTransaction`, `BatchOperation` or `ReadTransaction` is not
caught: it reaches BloodHound unchanged, with its own stack. The driver settles the write on the way
out (`settleWriteTransactionPanic` and the deferred handlers in [`driver.go`](driver.go)): a
`WriteTransaction` whose code panicked was rolled back by DAWGS, so it settles as "nothing
happened", and one that panicked after its code returned settles like a failed final COMMIT; a
mid-transaction `Commit` whose own commit panics is the exception, and settles itself before the
panic unwinds any further, because that panic can land after PostgreSQL made the commit durable; a
batch records a fallback and applies, because the panic may have come between a write and its
record; a read transaction has DAWGS close its transaction, if it opened one, without committing,
and applies the writes it noted. A panic inside DAWGS's own `ReadTransaction`, which runs on a
goroutine of its own once a read needs it ([§5.4](#54-the-read-side)), reaches BloodHound with its
own value too, raised again on BloodHound's goroutine, so its stack shows where BloodTrail raised it
rather than where it arose; the stack where it arose is logged at Error. The overridden methods
settle a panic too, and do not catch it either: `Run` and `WipeGraph` split it exactly as the table
above splits their errors, because their own "reached the commit step" flag is as true for a panic
as for an error, while `SetDefaultGraph` and the two kind deletes record a fallback and apply --
unlike an error from the same call, a panic is no evidence that the call had no effect, and
`SetDefaultGraph`'s can arise after the in-process retarget it makes. Without this, a panic inside
one of them (`WipeGraph` runs a callback its caller supplies) left its counter increment unresolved,
and the process then wrote no snapshot file until it restarted ([§13.1](#131-the-counter)).

### 5.6 OpenGraph data

OpenGraph data ([§2.1](#21-bloodhound-and-attack-graphs)) reaches the graph through the same driver
calls collector data does, so BloodTrail needs nothing OpenGraph-specific. The integration suite
replays the calls BloodHound v9.6.0 makes for it (unchanged through v9.7.1) and checks every step
against the plain PostgreSQL driver ([§16.2](#162-differential-tests-against-postgresql)):

- **Uploads.** An upload runs in one `BatchOperation`. BloodHound registers the upload's source kind
  and node kinds in the `kind` table and calls `RefreshKinds`, which for kinds only added is the
  PostgreSQL driver's own plus one query ([§5.3](#53-the-wrapper)). It then upserts nodes with
  `UpdateNodeBy` and edges with `UpdateRelationshipBy`, all identified by exactly `["objectid"]`:
  the upserts write-through records by key ([§12.2](#122-what-the-observers-record)). So every node
  and edge of an upload is replayed without a reload, stub endpoints included, and so is an Active
  Directory user that gains the source kind through a hybrid edge.
- **Endpoints named by name or property** are first resolved to an `objectid` by a read in a
  transaction of its own. That read is a builder `Query` returning a property, which the wrapper
  never answers from memory ([§5.4](#54-the-read-side)), so it goes to PostgreSQL.
- **Reads** are answered from memory: Cypher over custom kinds (scans over every OpenGraph value
  type, multi-kind and stub nodes, variable-length paths, `shortestPath`, `allShortestPaths` (both
  of PostgreSQL's answers under DAWGS v0.x, [§2.6](#26-cypher-and-how-dawgs-translates-it)), hybrid
  AD-to-OpenGraph paths, aggregates), builder counts, and the pathfinding endpoint. That endpoint
  looks both nodes up with `First`, which goes to PostgreSQL, then asks `FetchAllShortestPaths` for
  the pair over the edge kinds the extension marks traversable, which the path engine answers
  ([Section 9](#9-the-shortest-path-engine)).
- **"Clear database"** calls `DeleteRelationshipsByKinds` for the chosen edge kinds, and
  `DeleteNodesByKinds` for the chosen source kinds (those kinds included) or for sourceless data (no
  kind included, every registered source kind excluded); both node deletes also exclude BloodHound's
  `MigrationData` kind. Each is applied by reading back, from PostgreSQL, the rows of the replica it
  may have removed ([§12.1](#121-record-the-keys-then-read-back-the-truth)). A failed upload can
  leave behind a source kind that PostgreSQL has registered but no row carries. The replica learns
  kinds from its last full load (or, started from a snapshot file, from the kind table the boot
  merges in, [§14.3](#143-boot)) and from the rows it reads back, so it may not know that name;
  read-back resolves it out of PostgreSQL's kind table ([§12.3](#123-reading-back)), and the
  sourceless delete that excludes it replays without a fallback.
- **What still goes to PostgreSQL**: a query naming a kind PostgreSQL has registered but the replica
  has not learned, such as that failed upload's source kind (declined as `unsupported`, or as
  `unknown_kind` for an edge kind under DAWGS v1.0,
  [§11.11](#1111-edge-kinds-postgresql-does-not-know)); and the same shapes that delegate for any
  other data.

**Code.** [`driver.go`](driver.go): `Open`, `Driver`, `ReadTransaction`, `WriteTransaction`,
`settleWriteTransactionPanic`, `resolveWriteTransactionFailure`, `BatchOperation`, `Run`,
`WipeGraph`, `settleOverrideWrite`, `settleOverridePanic`, `SetDefaultGraph`,
`RefreshKinds`, `DeleteNodesByKinds`, `DeleteRelationshipsByKinds`, `settleDeleteFailure`, `Close`.
[`transaction.go`](transaction.go):
`wrappedTransaction`, `pgTx`, `bound`, `readWrites`, `readQueryMutates`.
[`pg_read.go`](pg_read.go): `pgRead`.
[`node_query.go`](node_query.go),
[`relationship_query.go`](relationship_query.go): the recording builders.
[`write_observer.go`](write_observer.go): `observingTransaction`, `observingBatch`,
`observingNodeQuery`, `observingRelationshipQuery`, `hasUpdatingClause`,
`recordUpdatingFinalCriteria`, `scopeSlot`, `ensureBumped`, `settleCommitPanic`.
[`writepool.go`](internal/engine/writepool.go): `writePathPool`.
[`servepool.go`](internal/engine/servepool.go): `serveReadPool`.
[`dialect.go`](internal/engine/dialect/dialect.go): `Dialect`, `Linked`, `LinkedDawgsVersion`,
`FromDawgsVersion`, the version table. [`dialect_check.go`](internal/engine/dialect_check.go):
`CheckDialect`, `confirmDialect`, `rejectDialect`, `dialectOff`.

---

## 6. The in-memory replica

All of the replica's data structures live in [`internal/engine/snapshot`](internal/engine/snapshot).
The replica has three layers:

- a **base snapshot** (`Snapshot`): a complete, compact, immutable copy of the graph, built from
  PostgreSQL or read from a file;
- zero or more **segments** (`Segment`): small immutable deltas, one per applied write;
- a **view** (`View`): a base plus its stack of segments, which is what every query reads.

### 6.1 The base snapshot: topology

```go
type Snapshot struct {
    GraphID     int32
    GraphIDs    []uint64   // dense id -> database id, strictly ascending
    OutOffsets  []uint64   // forward CSR offsets, len N+1
    OutTargets  []NodeID   // forward CSR: target of each out-edge (NodeID = uint32)
    OutKinds    []KindID   // kind of each out-edge (KindID = int16)
    OutEdgeIDs  []uint64   // database id of each out-edge
    InOffsets   []uint64   // reverse CSR offsets, len N+1
    InTargets   []NodeID   // reverse CSR: the SOURCE of each in-edge
    InKinds     []KindID
    InEdgeIdx   []uint32   // reverse slot -> forward slot of the same edge
    KindOffsets []uint32   // per node, into NodeKinds (len N+1)
    NodeKinds   []KindID   // every node's kinds, flattened
    MaxKindID   KindID
    Kinds       *KindTable // kind id <-> name, for the whole database
    Props       *PropStore // node properties (§6.2)
    DroppedEdges int       // edges skipped at build because an endpoint was missing
    BuiltAt     time.Time
    MultiGraph  bool       // the database holds more than one populated graph
    edgeIDPerm  []uint32   // forward slots sorted by edge id

    // derived at build or load time, never stored in the file:
    idIndex       map[uint64]NodeID   // database id -> dense id
    kindBitmaps   map[KindID]*Bitset  // one node set per node kind
    selfLoopKinds map[KindID]struct{} // edge kinds that have at least one self-loop
    edgeKindSeen  []bool              // does any edge carry kind k?
    // plus lazily built, memoized read indexes (§6.3)
}
```

The field choices follow from the workload:

- **Dense ids are 32-bit** (`NodeID`) and **kinds are 16-bit** (`KindID`), the same width PostgreSQL
  uses for kind ids.
- **Forward and reverse CSR.** Each node's forward section is sorted by (target, kind), each reverse
  section by (source, kind). The reverse CSR does not store a second copy of the edge id:
  `InEdgeIdx[i]` points at the forward slot of the same edge, so `OutEdgeIDs` is the single source
  of truth for edge ids.
- **Finding an edge by its database id** needs no hash map: `edgeIDPerm` lists forward slots in
  ascending edge-id order, and `EdgeByID` binary-searches it.
- **Node kinds** are stored twice: a flat per-node list (a node may carry several kinds), and one
  **node set per node kind**, so "every `User`" is a ready-made set with an O(1) member count. A set
  is a dense, uncompressed bitset sized to the node count, unless at most one node in 128 carries
  the kind. Then it is a sorted list of its members, with a small hash table over them to answer
  membership tests (`newSparseBitset`). Callers cannot tell the two apart. The second form exists
  because an OpenGraph upload names its own kinds: with a full-width bitset for each, 9,000 kinds
  that one node each carried took 1.1 GB on a million-node graph.
- **Edges carry no properties in the replica.** Edge properties are fetched from PostgreSQL only for
  the edges a served answer actually returns ([§8.4](#84-completing-the-answer)). This keeps the
  replica's size driven mainly by topology; edges outnumber nodes about ten to one in the synthetic
  benchmark graphs (about 2.4 to one in the end-to-end benchmark graph).

**A worked example.** Nodes with database ids 10, 20 and 30, and four edges:

```
edge 101: 10 → 30, kind 5          edge 103: 20 → 30, kind 7
edge 102: 10 → 20, kind 5          edge 104: 10 → 20, kind 3
```

Dense ids: 10 → 0, 20 → 1, 30 → 2, so `GraphIDs = [10, 20, 30]`. Node 0 has three outgoing edges,
node 1 one, node 2 none:

```
OutOffsets = [0, 3, 4, 4]

forward slot:   0     1     2     3
OutTargets  = [ 1,    1,    2,    2  ]
OutKinds    = [ 3,    5,    5,    7  ]
OutEdgeIDs  = [104,  102,  101,  103 ]

InOffsets   = [0, 0, 2, 4]
InTargets   = [0, 0, 0, 1]     (the sources)
InKinds     = [3, 5, 5, 7]
InEdgeIdx   = [0, 1, 2, 3]     (edge id = OutEdgeIDs[InEdgeIdx[i]])
edgeIDPerm  = [2, 1, 3, 0]     (slots in edge-id order: 101, 102, 103, 104)
```

To find where database node 10 points: the id map gives dense 0; `OutOffsets[0..1]` is `0..3`, so
its edges are slots 0 to 2, leading to dense 1 (kinds 3 and 5) and dense 2 (kind 5), that is,
database nodes 20 and 30. The whole operation is one hash probe followed by a contiguous array scan.

**Building a snapshot.** A `Builder` accepts nodes in strictly ascending database-id order (which
becomes the dense numbering) and edges in any order. `Build()`:

1. resolves each edge's endpoints to dense ids; an edge with a missing endpoint is dropped and
   counted in `DroppedEdges`;
2. packs the forward CSR with a counting sort by source, then sorts each node's section by (target,
   kind);
3. packs the reverse CSR by counting-sorting the forward slots by target, recording each forward
   slot index as it goes;
4. sorts `edgeIDPerm` by edge id;
5. calls `finalizeDerived`, which computes the id map, the kind bitsets, `MaxKindID`,
   `edgeKindSeen`, `selfLoopKinds` and the objectid index from the packed arrays.

`finalizeDerived` is the single derivation for every way a snapshot comes into existence: a fresh
build, a file load, and a compaction. The derived structures are never stored, so they can never
disagree with the arrays they are derived from. Structures sized by the highest kind id are sized
in Go's `int`, not in the 16-bit `KindID`: PostgreSQL's last possible kind id is 32,767, and
32,767 + 1 in 16 bits wraps to a negative size, which once made every build at that id panic.

### 6.2 Node properties

Node property bags live in one `PropStore` per snapshot
([`props.go`](internal/engine/snapshot/props.go)):

```go
type PropStore struct {
    names       []string          // interned property names, indexed by PropID (uint16)
    ids         map[string]PropID
    entries     []propEntry       // all nodes' entries; each node's run sorted by PropID
    nodeOffsets []uint32          // len N+1, into entries
    arena       []byte            // one shared byte buffer for text and raw JSON
    objectIndex    map[string]NodeID   // objectid -> node
    objectIndexDup map[string][]NodeID // only for objectids carried by several nodes
}

type propEntry struct {  // 24 bytes in memory, 19 on disk
    prop PropID          // which property
    kind uint8           // null | false | true | number | string | array | object
                         //   | number stored in a non-canonical spelling (below)
    num  float64         // numbers, inline
    ref, len uint32      // byte range in the arena, for strings, arrays and objects
}
```

- **Names are interned.** `objectid` is stored once for the whole graph, not once per node.
- **Values are compact.** `true`, `false` and `null` live entirely in `kind`; numbers live inline as
  `float64`. Strings are stored unescaped in the arena and handed out without copying (the store is
  immutable, so that is safe). Lists and nested objects are stored as their raw JSON text and
  decoded when read.
- **Reading property p of node n** takes the node's short run of entries and binary-searches it by
  PropID.
- **Absent and null stay distinct**: a missing key reads as "absent", a stored JSON `null` as
  "present, null".
- **The objectid index** maps each text `objectid` to its node. BloodHound's schema makes objectids
  unique within its graph, but the index does not rely on that: any duplicates are kept in a side
  map, and lookups return a *set*. The index's keys point into the arena, so objectid strings are
  not stored twice.

Properties are parsed when a node is loaded. Numbers go through Go's `encoding/json`, which reads
every number as `float64`. PostgreSQL's `jsonb` keeps more: the exact value (9007199254740993 stays
itself, where the nearest `float64` is 9007199254740992) and the spelling (`1.0` stays `1.0`, and
its text `'1.0'` is what a cast reads). So a number whose stored spelling differs from its canonical
rendering, `strconv.FormatFloat(f, 'f', -1, 64)` of its `float64` (`numberSpellingCanonical`), gets
an entry kind of its own, `propKindNumberNonCanonical`: `1.0`, `2.50`, or an integer its `float64`
cannot spell back, such as 9007199254740993 (beyond 2⁵³). Its value is still the nearest `float64`;
the kind exists to mark the property, and the Cypher planner declines any query that reads a
property holding such a number ([§11.2](#112-matching-dawgss-semantics)). Under DAWGS v1.0 a query
that returns a node holding one as a value declines too, since v1.0 returns that number exactly.
BloodHound's own ingest writes canonical numbers, so such properties are rare. A list or object
keeps PostgreSQL's own JSON text, spellings included, which is what lets the v1.0 rules decode it
as v1.0 does (`View.PropNodeMapExact`).

### 6.3 Read indexes that PostgreSQL does not have

Most property conditions have no usable index in PostgreSQL ([§2.5](#25-the-postgresql-backend)).
BloodTrail builds its own on demand. Every one of them may return *extra* candidates, which are
always re-checked, but must never omit one. None is stored in the snapshot file.

| Index | File | What it holds | Built | Used for |
|---|---|---|---|---|
| String index | [`propindex.go`](internal/engine/snapshot/propindex.go) | For one property: the nodes carrying it as text, sorted by value, and sorted by *reversed* value | Lazily, per property | `=`, `STARTS WITH` (binary search), `ENDS WITH` (binary search on reversed text: "ends with `-512`" becomes "starts with `215-`"), `CONTAINS` (scan of the carriers) |
| Value index | [`valueindex.go`](internal/engine/snapshot/valueindex.go), [`valueindexcache.go`](internal/engine/snapshot/valueindexcache.go) | For one property: the hash of each exact value → nodes, and for list properties the hash of each element → nodes | Lazily, per property, within a byte bound (below) | `n.p = <literal>`, `'x' IN n.listProp`, and OR-combinations of those |
| Distinct-value count | [`valueindex.go`](internal/engine/snapshot/valueindex.go) | How many different text values a property has (the count stops early at a cap) | Lazily, memoized | Deciding whether to evaluate a regular expression once per distinct value |
| Value shape | [`valueshape.go`](internal/engine/snapshot/valueshape.go) | Whether any node carries the property as something other than text (or other than a list of text) | Lazily, per property | Guarding the text-based anchors (below) |
| Number spellings | [`valueshape.go`](internal/engine/snapshot/valueshape.go), [`props.go`](internal/engine/snapshot/props.go) | Whether any number the property holds, as its value or inside a list or object, is stored in a non-canonical spelling (`View.NumbersCanonical`) | **Eagerly** for a new base (one pass over the property store), and once per segment when it is built | Declining every read of such a property ([§11.2](#112-matching-dawgss-semantics)) |
| Edge-kind endpoints | [`edgekindindex.go`](internal/engine/snapshot/edgekindindex.go) | For each edge kind: the sorted list of nodes with such an edge going out, and separately coming in | **Eagerly**, for every new base before it is adopted, outside the publishing lock (`Snapshot.Warm` through `warmNewBase`, which also derives the number-spelling facts) | Starting a search from the rare side of a rare edge kind |

**What a value index costs.** The value index stores no values, only a 32-bit hash of each, sorted,
and packed lists of node ids: 4 bytes per node listed and 8 per distinct value, so at most 12 bytes
per value the property holds. Two values with the same hash share a list, which adds a candidate the
re-check then drops, and never loses one. Which properties are indexed depends on what clients ask
about, so one base keeps at most 64 bytes per node of these indexes, or 64 MiB if that is more
(`valueIndexBytes`). When a new one does not fit, the least recently used are dropped, and built
again if asked for. An index that would exceed the whole bound alone is never used: the property is
marked, and its queries take the candidates they would take without an index. A text equality the
string index has just answered does not build one.

**Why the value-shape guard exists.** The string index only contains nodes whose value *is* text.
But DAWGS v0.x evaluates `STARTS WITH`, `CONTAINS`, `IN [...]` and similar on the *text form* of any
value ([§2.6](#26-cypher-and-how-dawgs-translates-it)), so in PostgreSQL the number `12345` matches
`STARTS WITH '12'`. If BloodTrail started such a query from the string index, it would never even
look at the numeric node, and could return a shorter answer than PostgreSQL. So before using a
text-based index, the planner asks the view `StringValuesOnly(name)` (or `StringListValuesOnly` for
list properties): "does every node that carries this property carry it as text?". If not, the index
is not used, and the per-row evaluation sees every candidate (and declines if it meets a value it
cannot evaluate the way PostgreSQL would). Under DAWGS v1.0, `STARTS WITH`, `ENDS WITH` and
`CONTAINS` match text values only, so for them the guard declines lookups it need not; it is kept,
since skipping an index costs time, never correctness. `IN [...]` still compares the `->>` text
under v1.0 (`(properties ->> 'p') = any(array[...]::text[])`), so for its lookups
(`extractStringInAnchor`) the guard stays required. The first such question for a property after
each new base scans all nodes once; the answer is then memoized. On an overlay, each view also keeps
the same two flags for the values written since its base was built, and `StringValuesOnly` and
`StringListValuesOnly` consult both. The regular-expression anchor
([§11.5](#115-turning-conditions-into-index-lookups)), which gathers its candidates through
`NodesMatchingString`, once consulted the delta's lists of values instead of its flag. A
delta-written object or empty list has no entry in those lists, so such a node was left out of the
candidate set instead of reaching the per-row evaluation that declines the query. It now reads the
flag.

**Why the edge-kind index exists.** The "All Global Administrators" query in one of BloodHound's two
pre-built lists, `(:AZBase)-[:AZGlobalAdmin*1..]->(:AZTenant)`, had been starting a traversal from
all 84,481 `AZBase` nodes to reach the single `AZGlobalAdmin` edge in the graph. PostgreSQL answers
it with one index lookup on `edge.kind_id`. With the edge-kind index, BloodTrail starts from the one
node that actually has such an edge. It is built eagerly because building it on the first query that
needed it cost more than 200 ms.

A pattern usually names several relationship kinds (`[:MemberOf|AdminTo]`, or upwards of sixty in
the shipped shortest-path queries), and its candidates are then the union of those kinds' lists. The
planner asks for the same union several times per query, so unions are memoized
(`edgeKindIndex.unions`), together with each view's union of the base and delta lists. The memo once
had no bound: which kinds a query names is up to whoever writes it, and each new combination kept a
list about the size of the graph's node count until the base was replaced, so a few hundred queries
from any user allowed to run Cypher could exhaust the process's memory. It is now bounded in
proportion to the graph, never to the number of queries: room for eight unions of 4 bytes per node,
with a floor of 64 MiB (`endpointCacheBytes`), split evenly between base unions and views' merged
copies, each half evicting its least recently used entry first. That is about 145 MiB on the
4.76-million-node benchmark graph. Eight is what keeps the shipped prebuilt queries' alternations
resident however large their unions get: the 67-kind Active Directory and 42-kind Azure pathfinding
lists, each asked in both directions, are four unions on the base and four merged copies on the
current view. The split keeps a write from costing the base its unions: every write publishes a new
view, and its merged copies evict only view entries, the previous view's first. On a view with
segments, the view's own entry is looked up before the base union, which is fetched or built only
when that misses; fetching it first, as the code once did, kept a near-full-size base union hot
beside every merged copy, and the AD list alone could then need more than a fixed 64 MiB. A union
too large for its half is never memoized and is rebuilt on every call. Any rebuild, after an
eviction or of a set too large to keep, is plan-time work the work meter does not charge: one pass
over the lists of the kinds it combines, asked for a number of times that grows with the query's
size and not with the data, so its cost is bounded by the query's size times the endpoints in the
graph.

### 6.4 Segments: the write-through deltas

A write never modifies a snapshot. Each applied write becomes one immutable `Segment`
([`segment.go`](internal/engine/snapshot/segment.go)):

```go
type Segment struct {
    nodeIDs    []uint64                 // database ids of the nodes touched, sorted
    nodeStates map[uint64]NodeSegState  // per node: a tombstone, or its kinds + full property bag
    edgeIDs    []uint64
    edgeStates map[uint64]EdgeSegState  // per edge: a tombstone, or its (start, end, kind)
    names []string; ids map[string]PropID; arena []byte  // the segment's own property store
    addedKinds    map[KindID]string     // kinds first seen in this write
    objectIndex   map[string][]uint64
    selfLoopKinds map[KindID]struct{}   // live self-loops this segment introduces
    edgeKinds     map[KindID]struct{}   // edge kinds live in this segment
}
```

Three properties matter:

1. **Segments are keyed by database id, never by dense id.** A segment therefore stays meaningful
   when it is placed on top of a *different*, newer base, which compaction relies on
   ([§14.1](#141-compaction)).
2. **A node state is a complete replacement.** Its kinds and property bag are the post-commit truth
   read back from PostgreSQL, not a patch against the previous state, so no merging logic is ever
   needed.
3. **Tombstones are explicit.** "This id no longer exists" is a first-class state, so deletions,
   cascades and partially failed batches are all represented the same way.

`MergeSegments` collapses a stack of segments into one, newest state winning per id. It keeps each
state's reference into its original segment's property store rather than copying property bytes, so
a merge costs time proportional to the number of entities, not their bytes. The price is memory: one
state that survives keeps the whole segment that wrote it alive, including the bags later writes
replaced, until a compaction copies the live ones out ([§14.1](#141-compaction)). A merged segment's
`ApproxBytes` therefore includes every segment it still refers to.

### 6.5 The view: a base plus deltas

A `View` ([`view.go`](internal/engine/snapshot/view.go)) is a base plus a list of segments, plus
memoized helper structures. `View.WithSegment(seg)` returns a **new** view with a copied segment
list; the old view is untouched and may still be serving queries. A view answers questions as
follows.

- **Node identity.** A node that exists only in segments gets a *virtual* dense id,
  `base.NodeCount() + i`, in ascending database-id order. A tombstoned base node keeps its dense id
  (so `NodeCount` never shrinks) and `Alive(n)` reports whether it still exists; liveness is one bit
  test against a bitset of dead ids.
- **Overrides.** A node some segment touched is *overridden*: its kinds and properties come from the
  newest state for it. A second bitset marks overridden base nodes, so the common case (an untouched
  node) costs one bit test rather than a hash lookup. A code comment records why: with a delta of a
  few thousand written nodes, the map-only version made
  `MATCH (u:User) WHERE u.name CONTAINS 'ADMIN'` spend 790 ms of engine time, against 75 ms with an
  edges-only delta.
- **Kinds.** `NodesOfKind(k)` returns the base's set when there are no segments, and otherwise a
  memoized merged one, in whichever of the two forms its size calls for: base members no segment
  overrides, plus live segment nodes that carry `k`. A kind that no base node and no live segment
  node carries gets one shared empty set and is not memoized. Any name in the kind table is a valid
  label, relationship kinds included, and memoizing a full-width bitset for each one asked about
  once let a client hold 131 KB per kind per view on a million-node graph.
- **Adjacency.** A node's edges are its base CSR slots, minus slots whose edge a segment touched
  (tracked in a bitset over forward slots) and minus edges to dead nodes, followed by the segments'
  own live edges. Walking that union through a callback for every node was the dominant cost of
  reading through an overlay, so the view marks *dirty* nodes (those whose edge lists differ from
  the base) and provides fast paths: `CleanOut(n)`/`CleanIn(n)` return the base CSR slice directly
  for a clean node, and a small merged CSR covering only dirty and virtual nodes is built once per
  view, so `OutSlices`/`InSlices` serve every node from either the base arrays or that merged copy.
- **Properties** are resolved by **name** (`PropValueByName`), because each segment interns its own
  property names.
- **Edge kinds.** `EdgeKindPresent(kinds)` answers "does any edge of these kinds exist at all?" from
  the base's `edgeKindSeen` plus each segment's `edgeKinds`, so a query over relationship kinds that
  do not exist can be answered without walking anything.
- **Self-loops.** `SelfLoopHazard(kinds)` reports whether any admissible edge kind has a self-loop
  (an edge from a node to itself) anywhere in the view ([§11.7](#117-executing-the-pattern)).

The expensive helper structures (the merged segment, the dead and overridden bitsets, the touched
edge slots, and the delta, dirty and merged adjacency) are built on the **write path**: `Apply`
calls `View.Warm()` before publishing a new view ([§12.4](#124-apply-step-by-step)), so the first
query on a new view does not pay for them. Merged kind bitsets and endpoint lists stay lazy. The
cost of the merged segment, the tombstones and the delta adjacency is proportional to the total size
of the delta, measured at about 290 ns per delta entry (about 21 ms at 65,536 entries), and that
figure sets the compaction threshold ([§14.1](#141-compaction)). The dirty and merged adjacency also
cost in proportion to the degree of every base node the delta touches: one new edge into a hub
copies the hub's whole edge list.

### 6.6 Two lessons written into the view

Two rules in the code exist because each was once violated and produced a wrong answer that
BloodTrail actually served.

- **Resolve properties by name, and fail closed.** `View.PropIDByName` looks a name up in the
  *base's* intern table only. On a fresh install the base is nearly empty (the whole graph arrives
  through write-through, as segments), so "the base never interned `objectid`" says nothing about
  whether any node carries it. An index lookup that treated that miss as "no node carries it" served
  `MATCH (t:Group) WHERE t.objectid ENDS WITH '-512'` as **zero rows**. The rule since then: resolve
  by *name* (`NodesWithStringByName`, `PropValueByName`), and when a base-only fact must gate
  behaviour, decline rather than return nothing.
- **Endpoint lists must stay sorted.** On an overlay, `EdgeKindEndpoints` once concatenated the
  base's sorted endpoint list with the delta's. Each half was sorted, the whole was not, and the
  interpreter *binary-searches* that list. A node whose only admissible edge had arrived in a delta,
  with a lower dense id than the base's endpoints, was judged unable to continue a path, and paths
  through it vanished from a served answer. The lists are now merged in order, pinned by
  `TestTrailContinuesThroughADeltaOnlyEdge` and `TestEdgeKindEndpointsAreSortedOnAnOverlay`.

### 6.7 Fold

`Fold(base, segments)` ([`fold.go`](internal/engine/snapshot/fold.go)) produces a fresh base from a
view, without touching PostgreSQL and without parsing any JSON:

1. merge the segments;
2. walk the base's ascending database ids and the delta-added ids together (a two-pointer merge), so
   dense ids are renumbered in database-id order; tombstoned nodes are skipped, overridden and added
   nodes take their kinds and already-parsed property entries from their segment, untouched nodes
   are copied as they are;
3. keep every base edge the delta did not touch, plus every live delta edge whose endpoints are
   both live; an edge into a node the delta tombstoned is dropped, while an edge whose endpoint
   neither the base nor the delta knows yet is *pending* (below);
4. run a full `Build()`, carrying the base's watermark lineage over ([§13.5](#135-the-lineage)).

A pending edge exists because writes are applied in the order their calls finish, not the order
they committed: an edge's segment can be published before the segment of the node it points to,
and the view shows the edge as soon as the node arrives. Compaction therefore uses
`FoldWithPendingEdges`, which returns such edges in a small edge-only segment instead of dropping
them, and keeps that segment on top of the new base until the endpoint lands
([§14.1](#141-compaction)). (PostgreSQL has no foreign key from an edge to its nodes, so an
endpoint may also never arrive; the edge then stays pending, invisible, as it is in the view, and
every later fold carries it again — which the post-compaction save recognizes as a delta that can
never empty, [§14.2](#142-the-snapshot-file).) The shutdown save uses `FoldWithPendingEdges` too,
for the opposite reason: a save happens only when every counted write has been applied, so no
endpoint write is still on its way and dropping such an edge is very probably right — but the file
cannot record that it is short, so a fold that reports anything pending refuses the save instead
([§14.2](#142-the-snapshot-file)). Plain `Fold`, which drops them silently, now has no caller
outside this package's tests.

A randomized property test (`TestFoldMatchesStackedOverlay`) checks that a folded base and the
layered view it came from are equivalent, compared by database id.

**Code.** [`snapshot.go`](internal/engine/snapshot/snapshot.go) (`Snapshot`, `ApproxBytes`,
`EdgeByID`), [`builder.go`](internal/engine/snapshot/builder.go) (`Builder`, `Build`,
`finalizeDerived`), [`bitset.go`](internal/engine/snapshot/bitset.go),
[`kinds.go`](internal/engine/snapshot/kinds.go), [`props.go`](internal/engine/snapshot/props.go),
[`propindex.go`](internal/engine/snapshot/propindex.go),
[`valueindex.go`](internal/engine/snapshot/valueindex.go),
[`valueindexcache.go`](internal/engine/snapshot/valueindexcache.go),
[`valueshape.go`](internal/engine/snapshot/valueshape.go),
[`deltapropindex.go`](internal/engine/snapshot/deltapropindex.go),
[`edgekindindex.go`](internal/engine/snapshot/edgekindindex.go),
[`segment.go`](internal/engine/snapshot/segment.go) (`Segment`, `SegmentBuilder`, `MergeSegments`),
[`view.go`](internal/engine/snapshot/view.go) (`View`, `WithSegment`, `Warm`),
[`fold.go`](internal/engine/snapshot/fold.go) (`Fold`, `FoldWithPendingEdges`),
[`viewcheck.go`](internal/engine/snapshot/viewcheck.go) (consistency checkers used by tests).

---

## 7. Loading the replica from PostgreSQL

The replica is loaded from PostgreSQL at startup (unless a saved copy can be used,
[§14.3](#143-boot)) and whenever the engine recovers from FALLBACK. Until a load finishes, every
query goes to PostgreSQL.

The load (`loadSnapshot` in [`load.go`](internal/engine/load.go)) reads everything inside **one**
`REPEATABLE READ, READ ONLY` transaction, so the kinds, nodes and edges all come from the same
instant of the database:

1. a probe that sets `MultiGraph` when more than one graph holds nodes:

   ```sql
   SELECT g.id FROM graph g
          CROSS JOIN LATERAL (SELECT 1 FROM node n WHERE n.graph_id = g.id LIMIT 1) AS has_node
    LIMIT 2
   ```

   It reads at most one node row per graph. Written as `WHERE EXISTS (...)`, PostgreSQL planned a
   hash join that read every node, about 0.1 s per million on every load. It comes first because it
   reads `graph`, which the load must lock before `node` and `edge` (the lock order below), and it
   names `graph` first, so it locks `graph` before the subquery's `node`
   (`TestMultiGraphProbeLocksGraphBeforeNode`);
2. `SELECT id, name FROM kind`, the global kind table;
3. `SELECT id, kind_ids, properties FROM node WHERE graph_id = $1 ORDER BY id`; the ascending order
   is what makes dense ids follow database ids;
4. `SELECT id, start_id, end_id, kind_id FROM edge WHERE graph_id = $1`, without edge properties;
5. the watermark counter (`select counter from bloodtrail_watermark where id = 1`) and, when the
   engine loads with a snapshot directory configured, the watermark lineage
   (`select lineage from bloodtrail_watermark where id = 1`), as the transaction's last
   statements, so they describe the instant the rows belong to ([Section 13](#13-the-watermark)).
   On a database without the table or the lineage column the read fails and aborts the
   transaction, which is why nothing follows it; the load is still used, and each failure says so
   at Warn under its own cause: a lineage that could not be read logs
   `could not read the watermark lineage`, and a counter that could not be read logs
   `could not read the watermark counter during the load`, which is what later refuses saves
   ([§13.4](#134-one-writer)) since nothing rebased the ledger onto it. A table or row that a
   write has already found missing is made again before the load begins, so that the load reads it
   ([§13.3](#133-when-a-bump-fails)).

**Lock order.** DAWGS v1.0's schema DDL (`AssertSchema`, its `schema_up.sql`) runs in one
transaction that takes `ACCESS EXCLUSIVE` on `graph` and then on `node` and `edge`. Another driver
can run it while a load is in flight: BloodHound's tool API (`/graph-db/switch/pg`,
`/pg-migration/neo-to-pg`), a second BloodHound process on the same database, or BloodHound's
v2.6.3 graph migration on a graph older than that. When the probe ran after the node and edge
scans, the load held `node` while it waited for `graph`, and the DDL held `graph` while it waited
for `node`. PostgreSQL then aborted one of the two with a deadlock: either the load, which is
retried, or the BloodHound operation, which fails. With `graph` read first, the DDL waits for the
load to finish instead. Every statement reads the same snapshot, so the order changes no result.
DAWGS v0.x takes no strong lock on `graph`, so its DDL waits on `node` either way
(`TestSnapshotLoadDoesNotDeadlockWithSchemaDDL`).

Decoding each node's JSON properties is the expensive step, so rows stream from a single cursor into
a pool of parser goroutines (one per CPU core), while a single consumer hands parsed nodes to the
builder in their original order. Parsing is parallel; dense-id assignment stays sequential. At about
five million nodes and 49 million edges, a full load takes 43 to 51 seconds (`bench/pathbench`,
`bench/applybench`).

**A load is adopted only if no write was applied while it ran.** The engine keeps a counter of
applied writes, `applyEpoch`. The load reads it before starting and compares it again, under the
lock that serializes all publishing, before publishing its result. If a write was applied in the
meantime, the load might be missing it, so it is discarded and retried. This occasionally throws
away a good load; it never publishes a stale one. Under a stream of writes that never pauses for as
long as a load takes (a long ingest, say), every load is discarded, and a FALLBACK lasts until the
writes pause: every query is still answered correctly, by PostgreSQL, at the cost of repeated full
loads. A load one of the two retry loops runs is also discarded once another adoption has already
done its job ([§12.5](#125-fallback)), rather than replacing that View with a second one. An
adopted load also brings the watermark bookkeeping up to the counter it read
(`adoptRebuiltViewAndRebase`, [§13.1](#131-the-counter)). The new base's eager index
([§6.3](#63-read-indexes-that-postgresql-does-not-have)) is built before the lock is taken
(`warmNewBase`), as it is for a compaction's fold and a snapshot file: it reads every edge (351 ms
measured at 3 million edges, so seconds at 49 million), and under the lock every write would wait
for it.

**A panicking load.** The load runs on a background goroutine that no request could recover a
panic for, so a panic there once ended the process, and a panic that depended on the data ended
it on every restart. `rebuildOnce` now recovers a panic on its own goroutine (the snapshot build,
the size check, the adoption) into an error and a FALLBACK (`recoverRebuildPanic`,
[`background_panic.go`](internal/engine/background_panic.go)): it logs
`bloodtrail: snapshot rebuild panicked` at Error with the stack, and the load is retried on the
long interval a panic gets ([§12.5](#125-fallback)). The goroutines that stream, decode and stage
the node rows need their own cover, because `errgroup` deliberately does not propagate a panic to
the goroutine that waits: each of the three roles runs through `goRecovered`, which turns a panic
into the load's own error with the stack it was raised on, and each parse job through
`parseLoadedProps`, which recovers one job at a time so the panic arrives as that node's parse
result and the consumer waiting on it is never stranded. Such an error never passes through
`rebuildOnce`'s own recover, so it carries a type (`loadPanicError`) the retry cadence recognizes
instead, and gets that same long interval rather than the seconds-scale one a transient failure
gets. The boot's attempt to start from the snapshot file is covered the same way, and also deletes
the file ([§14.3](#143-boot)).

**A property no replica can hold.** PostgreSQL's `jsonb` stores numbers of any size, and a `float64`
ends near 1.8 × 10³⁰⁸. A number past that as the value of a property, or a `properties` column that
holds no JSON object, fails the load (`snapshot.PropertyError`): stored as infinity or left out, it
would make an answer wrong. Every load of the same graph fails the same way, so the next one comes
after 10 minutes, and queries stay with PostgreSQL. The error names the node's database id and the
property and quotes at most 64 bytes of the value, which can be megabytes long. A write through the
driver that stores such a value ends in the same state: its read-back meets the same error, enters
FALLBACK, and that fallback's load meets it again. A number that large inside a list or an object
does not stop a load, since those are kept as text; a query that reads it declines.

**Memory limit.** If `BLOODTRAIL_MEMORY_LIMIT` is set, a load is refused when its snapshot needs
more than that: its estimated size plus room for one write
([§15.2](#152-what-the-estimate-leaves-out)). Whatever the engine had before stays in place (at
startup, that means no replica, so every query goes to PostgreSQL), and the load is retried every 10
minutes. The refusal does not wait for the whole graph: `snapshot.Budget` adds up what the rows
staged so far are certain to need, a few additions per node and one comparison per edge, and ends
the load, and its query, once that passes the limit. The sum is a lower bound of what the finished
snapshot is checked for, so it never ends a load that check would have accepted
(`TestBudgetNeverEndsALoadThatFits`): it leaves out what depends on the finished graph, such as the
kind sets and the objectid index, and counts an edge whose endpoint was never staged, which the
build drops, only until that decides the matter, when it looks the endpoints up. On 300,000 nodes
and as many edges, a load under a limit of 1 MiB ended after 18 ms and 2 MiB of heap, where reading
everything first had taken 0.8 s and 129 MiB.

**Code.** [`load.go`](internal/engine/load.go): `loadSnapshot` (and `LoadSnapshot`, the exported
form the benchmarks use, which reads neither the counter nor the lineage), `loadedWatermark`,
`loadKinds`, `loadNodes`, `goRecovered`, `parseLoadedProps`, `loadPanicError`, `loadEdges`,
`probeMultiGraph`. [`budget.go`](internal/engine/snapshot/budget.go): `Budget`, `BudgetError`,
`NeededBytes`, `MinOverlayBytes`. [`props.go`](internal/engine/snapshot/props.go): `PropertyError`.
[`engine.go`](internal/engine/engine.go): `rebuildOnce`, `refuseOverBudget`, `adoptRebuiltView`.
[`watermark.go`](internal/engine/watermark.go): `adoptRebuiltViewAndRebase`.
[`background_panic.go`](internal/engine/background_panic.go): `backgroundPanicked`,
`recoverRebuildPanic`, `bootFromSnapshotFile`, `recoverSnapshotFileBootPanic`.

---

## 8. Serving reads

### 8.1 The serving gate and the two states

Every serving entry point consults the same check:

```go
func servableView(loadState func() int32, loadView func() *snapshot.View) (*snapshot.View, bool) {
    serving := loadState() == stateServing // atomic, no lock: read FIRST
    view := loadView()                     // atomic pointer, no lock
    return view, view != nil && serving
}
```

(`serveState` calls it with the engine's two atomics.) The order of the two loads matters. The one
transition back to SERVING, a recovery load being adopted, stores the new view first and flips the
state second. Read the other way round, a query could pair the view from before the FALLBACK, which
lacks the write whose failure caused it, with the SERVING state the adoption has just restored.
Read state first, a SERVING answer means the adoption's view is already visible.

- **No view yet** (the startup load is still running): the query is declined with reason
  `no_snapshot`.
- **FALLBACK**: declined with reason `fallback`.
- **A database with more than one populated graph**: declined with reason `multi_graph`, by every
  serving path right after this check (the Cypher path a little later, after planning). DAWGS
  v0.x's PostgreSQL reads are not scoped to a graph, so a count, a listing or a path query there
  spans every graph, while the replica holds only the default one: an answer from it would be
  short. DAWGS v1.0 scopes those reads to the transaction's target graph, but the engine declines
  under both versions. A standard BloodHound deployment has nodes in one graph only.
- **Otherwise** the query runs from start to finish against **that** view. Views are immutable, so a
  write that lands while the query runs publishes a *new* view for later queries and cannot change
  what this query sees: the same guarantee a single SQL statement gets from PostgreSQL. (Indexes
  built on first use are built under their own small locks, so two queries needing the same new
  index may briefly wait for each other.) The one exception is an answer that is completed with
  rows read from PostgreSQL after the query has run, edge properties and pathfinding's nodes and
  edges: those rows reflect PostgreSQL when they are read, not the view, so such an answer reads
  them inside a PostgreSQL snapshot that holds exactly the view's state when the view has one, and
  is otherwise served only if no write can have landed in PostgreSQL outside the view meanwhile,
  and declined if one may have ([§8.4](#84-completing-the-answer)).

`BLOODTRAIL_ENGINE=off` short-circuits every entry point with `disabled`, and so does an
unrecognised DAWGS version, for which `Open` turns the engine off
([§5.2](#52-registration-and-open)). An engine constructed with an unknown dialect anyway, or one
whose dialect the startup self-check rejected, short-circuits every entry point right after that
check, with `dialect`.

Every publication of a new view (by a write, a rebuild, a compaction, or the startup file load)
happens under one mutex, `applyMu`, so publications are strictly ordered. Readers never wait for
it; the check above takes it for an instant only if it is free (`TryLock`), and declines if it is
not.

### 8.2 The three serving paths

| BloodHound call | Recognized by | Engine entry point | Section |
|---|---|---|---|
| `Relationships().Filter(…).FetchAllShortestPaths` | `recognize.FromCriteria` | `TryAllShortestPaths` → `traverse.AllShortestPaths` | [9](#9-the-shortest-path-engine) |
| `Nodes()…Count / FetchIDs / FetchKinds`, `Relationships()…Count / FetchIDs / FetchTriples / FetchKinds`, three row shapes via `Relationships()…Query` | `recognize.FromNodeCriteria`, `FromRelCriteria`, `FromReturning` | `TryNode*`, `TryRel*`, `TryRelQueryRows` | [10](#10-query-builder-serving) |
| `tx.Query(cypherText, params)` | DAWGS's Cypher parser, then `interpret.Plan` | `TryCypher` → `interpret.Execute` | [11](#11-the-cypher-interpreter) |

### 8.3 Declines

A decline is logged at Debug level with a `reason`:

| Reason | Meaning |
|---|---|
| `disabled` | `BLOODTRAIL_ENGINE=off`, or a DAWGS version the dialect table does not list ([§5.2](#52-registration-and-open)) |
| `dialect` | The startup self-check rejected the dialect, for the rest of the process; or the engine has no known dialect, which `Open` never builds an enabled engine with, so that case is a second line behind `disabled` ([§5.2](#52-registration-and-open)) |
| `no_snapshot` | No view has been adopted yet |
| `fallback` | The engine is in FALLBACK |
| `unresolvable` | A shortest-path endpoint could not be resolved |
| `self_endpoint` | Start and end overlap in a way PostgreSQL would reject (SQLSTATE 22023), or in a way that decides PostgreSQL's answer and the engine does not reproduce ([§11.7](#117-executing-the-pattern)) |
| `too_large` | The shortest-path search strategy's budget was exceeded |
| `memory_limit` | The shortest-path output exceeded the request's memory limit |
| `hydration` | Fetching properties from PostgreSQL failed, a row had disappeared, or a write may have landed in PostgreSQL outside the view the answer came from, which has no clean point ([§8.4](#84-completing-the-answer)) |
| `params` | The Cypher came with bound `$parameters` |
| `unsupported` | The query shape, or a value met during execution, is outside what the engine reproduces exactly |
| `multi_graph` | The database holds more than one populated graph (on every serving path) |
| `translate_gate` | DAWGS's own translator would reject the query, or translates it into SQL that PostgreSQL cannot run or answers differently from the query as written ([§11.10](#1110-the-translate-gate)) |
| `shortest_semantics` | The query has an `allShortestPaths` pattern, but DAWGS's translation does not settle which of PostgreSQL's answers it gets: it calls no all-shortest-paths function, functions of both kinds, or (DAWGS v1.0) one whose answer the engine does not reproduce ([§11.7](#117-executing-the-pattern)); or it gets the overall-shortest answer and its `WHERE` has a pattern predicate; or, under DAWGS v1.0, a shortest-path query runs in a read transaction PostgreSQL refuses it in ([§5.4](#54-the-read-side)) |
| `budget` | A row, work or memory budget was exceeded |
| `collation` | The answer depends on PostgreSQL's text ordering |
| `panic` | A recovered panic during execution or result building |
| `number_spelling` | Under DAWGS v1.0, the answer returns a node holding a number stored in a spelling the replica cannot give back ([§11.2](#112-matching-dawgss-semantics)) |
| `column_names` | Under DAWGS v1.0, the column names cannot be read off the query's translation ([§11.2](#112-matching-dawgss-semantics)) |
| `sort_key` | Under DAWGS v1.0, an `ORDER BY` name the engine sorts by a `RETURN` alias is not what the query's translation sorts by ([§11.2](#112-matching-dawgss-semantics)) |
| `unknown_kind` | Under DAWGS v1.0, a relationship pattern names a kind the view does not hold, and PostgreSQL holds it or could not be asked ([§11.11](#1111-edge-kinds-postgresql-does-not-know)) |
| `error` | Anything else (for example, a kind name that could not be mapped, or a request whose context was cancelled) |

The query-builder path adds `no_kind_constraint`, `unsupported_order` and `projection_mismatch`, and
logs under its own message (`bloodtrail: builder engine declined`).

### 8.4 Completing the answer

The replica holds node kinds and properties but no edge properties, so an answer that includes edges
needs one more trip to PostgreSQL ([`hydrate.go`](internal/engine/hydrate.go)):

- **Cypher answers** take nodes (kinds and properties) from the replica. Edge properties are fetched
  by edge id, in batches of 10,000 ids:
  `SELECT id, properties FROM edge WHERE graph_id = $1 AND id = ANY($2)`.
- **`FetchAllShortestPaths` answers** take only the topology from the replica, then fetch *both*
  nodes (id, kinds, properties; one query by id) and edges from PostgreSQL. The path engine records
  each step as (from, to, kind) rather than an edge id, and the edge table's unique constraint makes
  that triple a key, so edges are fetched by triple, 500 triples a statement, with the statement
  read-back uses, which probes every triple through that unique key
  ([§12.3](#123-reading-back)).

The kind ids those rows carry, and every kind a builder answer lists ([§10.2](#102-execution)), are
named from the current view's kind table (`kindNamesByID`). DAWGS only ever adds rows to
PostgreSQL's `kind` table, and when BloodHound renames or deletes one, the `RefreshKinds` it calls
next ends the serving of a view that names it ([§5.3](#53-the-wrapper)), so an id the view names has
that name in PostgreSQL too. A view started from a snapshot file names every kind PostgreSQL held at
boot, not only those the file held: the boot merges PostgreSQL's table into the file's
([§14.3](#143-boot)). Kind names a query asks for are turned into ids the same way (`kindIDByName`).
Only a name or id the view does not hold goes to PostgreSQL, as one query on the `kind` table itself
(`readKindTable`), the same two statements read-back uses ([§12.3](#123-reading-back)), and a name
or id no row holds declines the query, except for the edge kinds of
[§11.11](#1111-edge-kinds-postgresql-does-not-know). DAWGS's kind mapper is not asked: its cache
belongs to one driver instance, so it misses a kind another instance created, or one this process
only met in a row it read back, and on a miss it reads PostgreSQL through a connection of
BloodHound's pool (DAWGS v1.0 then fails an id lookup outright, so an answer named only through it
would decline).

If any requested row has disappeared in the meantime (deleted since the view was captured), the
whole query is declined and PostgreSQL answers it. These round trips run under the caller's context,
so a cancelled request cancels them too.

These rows are read from PostgreSQL as it stands when they are read, while the rest of the answer
comes from the view the query captured: a Cypher row's nodes, a path's topology. A write that
commits in between, before its `Apply` has published a view holding it, would pair the two states: a
row with `a.v = 1` from the view and `r.v = 2` from PostgreSQL, a combination PostgreSQL never held.
So the engine samples the write path's counters (`sampleWriteQuiet`) just before it captures the
view, checks them again once the rows are read (`stillQuiet`), and declines with reason `hydration`
unless no write can have committed outside the view. Every write the driver makes is counted from
before its first statement until its `Apply` has run: a bumped write in the in-flight count
([§13.1](#131-the-counter)), one whose bump failed in the gap between the failure and settlement
generations ([§13.3](#133-when-a-bump-fails)). `Apply` retires it, increments the apply epoch and
publishes, all under `applyMu`. The answer is served only if no write was open when the view was
captured, and, read under `applyMu` (taken only if free) after the rows: none has opened or failed
its bump since, no `Apply` has run, the engine is still SERVING and the view is still the current
one. A write open at capture may have committed already, or may commit before the rows are read; one
opened later has either not been applied, and still counts, or has, and moved the epoch; and an
`Apply` already under way at capture has finished by the second check, so it has published a new
view or left SERVING. One other path retires a write: `ResolveAbandonedWrite`, outside `applyMu` and
without moving the epoch. That is sound only because it is reserved for writes that committed
nothing, which is the same premise the replica itself rests on, so the check relies on the driver's
calls to it being right: a transaction whose delegate failed or panicked
(`resolveWriteTransactionFailure`, `settleWriteTransactionPanic`), an overridden method that failed
before its commit step (`settleOverrideWrite`), a failed `SetDefaultGraph` or one that kept the
default graph ([§5.3](#53-the-wrapper)), and a delete that provably never reached PostgreSQL
(`deleteNeverExecuted`); every ambiguous outcome goes to `Apply` with a fallback instead. Writes
made without BloodTrail are outside this check, as they are outside the replica
([Section 19](#19-limitations)).

**Clean points.** That check alone declines nearly every such answer during an upload, which keeps a
write open almost all the time. So the engine also captures, whenever it can, a PostgreSQL snapshot
that holds exactly what a view holds, and reads the rows inside it
([`cleanpoint.go`](internal/engine/cleanpoint.go)). The moment to take one is the end of an `Apply`:
the writer that called it is blocked in that call, and during an upload it is usually the only
writer, so no write is open. There, still under `applyMu`, `markCleanPoint` first exports a snapshot
from a `REPEATABLE READ READ ONLY` transaction that stays open, on a connection of its own
(`pg_export_snapshot`, in one round trip that also ends the previous transaction), and only then
reads the write path. If no write is open, by the same counters as above, and the engine is SERVING,
it pairs the snapshot with the current view. A served read whose captured view is that very view
opens a transaction on the serving pool, imports the snapshot as its first statement
(`SET TRANSACTION SNAPSHOT`, sent in the same round trip as its `BEGIN`), reads its rows, commits,
and only then names their kinds (`readInViewSnapshot`, `completeFromPostgres`). It needs no second
check.

The pair holds for the reason the check does, applied at one instant. A write that committed before
the snapshot was counted open before its first statement, so before the snapshot. Since then it can
have been retired only by an `Apply`, which finished before this one took `applyMu` and so is in the
view, or by `ResolveAbandonedWrite`, which is reserved for writes that left nothing behind. A write
path read as quiet after the export therefore means every write in the snapshot is in the view, and
every write in the view committed before the snapshot. Reading the write path before the export
instead would let a write open and commit in between, inside the snapshot and outside the view
(`TestCleanPointIsNotMadeWhenAWriteCommitsBeforeTheExport`). The answer is the one PostgreSQL held
at the snapshot's instant: every write whose call had returned before the read began published a
view before returning, so it is in that view, and every write committed since is still open,
concurrent with the read. `Apply` makes a clean point only on its two normal returns that leave the
engine SERVING, after publishing and for a write that touched nothing, never from a deferred call:
an `Apply` that panics has already retired a write it never applied
([§12.4](#124-apply-step-by-step)), so its write path would read as quiet.

Everything PostgreSQL or a connection pooler refuses fails closed. A connection or an export that is
refused makes no pair and is not tried again for 30 seconds; a connection that has exported before
and then fails is replaced at the next `Apply`, and the `Apply` that found it failing makes no clean
point. Either is logged at Warn at most once every 30 seconds, and at Debug otherwise. A read whose
import is refused because an `Apply` that published nothing replaced its clean point meanwhile
retries once on the replacement, which is paired with the same view and so holds the same state. Any
other import that fails sends the read down the check above, which declines while a write is open,
and stops new reads from using the pair, unless the read failed because its own request was
cancelled. Its snapshot's transaction is ended at once as well only when PostgreSQL says the
snapshot no longer exists (`snapshotGone`): its exporting transaction or backend has ended, or the
import reached another server, which PostgreSQL reports the same way. A refusal that is the read's
own -- a connection of the serving pool that has failed, a pooler refusing transactions -- leaves
the snapshot to reads that already hold the pair, until rotation, the idle close or the cap ends it.
A pair a read holds stays true, since neither the view nor the snapshot can change.

A held snapshot holds back vacuum's horizon, and a `REINDEX CONCURRENTLY` (DAWGS v1.0.2's
`OptimizeStorage`) or `CREATE INDEX CONCURRENTLY` waits for every snapshot older than its own, so
the exporter never holds one long: every `Apply` ends the previous one, one held 30 seconds with no
write open and no `Apply` running is ended (the check above serves then), and none is held past five
minutes (`cleanPointReapDecision`). An `Apply` that ends with another write open makes no clean
point, and ends one whose view it replaced; one that published nothing keeps the current one. A
background compaction's publication, a reload's adoption and entering FALLBACK withdraw the clean
point and release its snapshot (`withdrawCleanPoints`); a segment-stack collapse leaves it to the
`markCleanPoint` that follows it in the same `Apply`, and the snapshot file is adopted only while
there is no view, so no clean point. The exporter is a connection of its own, never one of
BloodHound's pool, the write path's or the serving pool's, because it is held for as long as its
snapshot; its statements take no lock on any table and wait for nothing but PostgreSQL. The export
is one round trip at the end of an `Apply`, under `applyMu`, bounded by one second
(`cleanPointIOBound`). The bound covers that round trip, not everything `markCleanPoint` can wait
for: it can also end a snapshot it can no longer pair, or wait while the reaper or a withdrawal's
release ends one, each one more round trip bounded the same way. The exporter's connection is made
before the `Apply` takes `applyMu` (`prepareCleanPoint`), bounded by five seconds, so a slow connect
delays only the write whose `Apply` needed it, never the others. A read inside a clean point costs
two round trips more than a read outside, and holds one connection of the serving pool for its
statements and nothing else.

What remains of the cost: an answer that needs these rows still goes to PostgreSQL while a write is
open and its view has no clean point. That is the case for the first write after an idle spell, once
the last clean point has been released; while writes overlap, since the last `Apply` then ended with
one open; once a single write has been open five minutes, as BloodHound's ingest keeps one batch
open for a whole upload task; and for a view published by a compaction or a reload, which make no
clean point. Such an answer is declined before it runs, when a write was already open as the view
was captured and the view has no clean point: a Cypher query that returns an edge or a path variable
(`projectsEdgeOrPath`) is not executed, and a shortest-path search is not started, though one that
would have found no path then goes to PostgreSQL too. A Cypher answer holding no edge is still
served. A shortest path whose endpoint is given by criteria, looked up through the caller's
transaction and so outside any snapshot, never uses a clean point. Should the write path look open
with nothing in it moving for five minutes while such answers keep declining (an in-flight count or
failure generation that nothing resolves, or an `Apply` that never returns), the engine says so at
Warn, at most once a minute (`writeOpenWatch`); an upload never trips it, since every write it
applies moves the counters.

Measured during a 1,000,000-node ingest under BloodHound v9.9.0, with a query loop running through
the analysis phase: none of 264 answers that needed PostgreSQL's rows was declined, against 61 of
221 without clean points. The 90th-percentile latency of "Shortest paths to Domain Admins" was
323 ms against 2,597 ms, and of "Shortest paths to Domain Admins from Kerberoastable users" 149 ms
against 1,574 ms. A clean point cost a median of 0.12 to 0.24 ms at the end of its `Apply`, 2 ms at
most, with 72 to 117 of them per ingest, and the ingest took the same time, 286 s.

Every one of these trips, the kind lookups included, runs on the serving path's own pool
(`serveReadPool`, four connections), never on BloodHound's. The caller's read transaction may
already hold a connection of BloodHound's pool (once a call in it has gone to PostgreSQL,
[§5.4](#54-the-read-side)), and BloodHound's pathfinding always holds one by the time it asks for
its paths: it looks both endpoint nodes up first, through the same transaction. Drawing a second
connection from that pool made a burst of such reads wait on each other until their contexts
ended, which BloodHound's API does not set by default; the plain PostgreSQL driver runs the same
reads on the connection it holds. Nothing on the serving pool waits for anything while it holds a
connection: each statement reads its rows and returns its connection before the next one runs, a
read inside a clean point's snapshot runs its statements one after another on the one connection its
transaction holds, and a hydration names its kinds only once its node and edge queries have returned
their connection. A served read may hold a connection of BloodHound's pool while it waits for one of
the serving pool, never the other way round, so the two cannot wait on each other. A burst of served
reads queues for the serving pool's four connections instead.

Every statement on the serving pool is sent as PostgreSQL's unnamed statement, planned afresh for
its parameters on each execution, exactly as read-back's are ([§12.3](#123-reading-back)): the
pool's connections are as long-lived as the write path's, and the triple query above is read-back's
own, so a generic plan PostgreSQL settled on while the graph was small would read the whole
partition for every batch once the graph had grown. A statement that falls back to BloodHound's pool
carries that mode itself (`planSafeDB`;
`TestServedHydrationNeverRunsAGenericPlanCachedOnASmallTable`).

**Code.** [`engine.go`](internal/engine/engine.go): `Engine`, `serveState`, `servableView`, the
decline reasons (`reasonMultiGraph` among them), `TryAllShortestPaths`, `servePathQuery`,
`TryCypher`, `kindNamesByID`, `kindIDByName`, `CheckKinds`.
[`hydrate.go`](internal/engine/hydrate.go): `sampleWriteQuiet`, `stillQuiet`, `writeOpenWatch`.
[`cleanpoint.go`](internal/engine/cleanpoint.go): `markCleanPoint`, `snapshotExporter`,
`prepareCleanPoint`, `withdrawCleanPoints`, `cleanPointReapDecision`, `readInViewSnapshot`,
`completeFromPostgres`.
[`serve_cypher.go`](internal/engine/serve_cypher.go): `projectsEdgeOrPath`.
[`servepool.go`](internal/engine/servepool.go): `serveReadPool`, `readKindTable`.
[`serve_builder.go`](internal/engine/serve_builder.go),
[`serve_cypher.go`](internal/engine/serve_cypher.go), [`hydrate.go`](internal/engine/hydrate.go),
[`result.go`](internal/engine/result.go), [`rowresult.go`](internal/engine/rowresult.go).

---

## 9. The shortest-path engine

[`internal/engine/traverse`](internal/engine/traverse) answers one question: "the shortest paths
from a set of start nodes to a set of end nodes, over edges of these kinds, up to this depth", in
one of three modes that match the three answers PostgreSQL can give
([§2.6](#26-cypher-and-how-dawgs-translates-it), [§9.3](#93-the-search-strategies)): one path per
start/end pair, every shortest path of each pair, or every path of the overall shortest length. It
serves two callers: BloodHound's pathfinding page (through `FetchAllShortestPaths`), and
`shortestPath`/`allShortestPaths` patterns inside Cypher (through the interpreter,
[§11.7](#117-executing-the-pattern)).

### 9.1 What BloodHound sends

For `GET /api/v2/graphs/shortest-path?start_node=A&end_node=B`, BloodHound first looks the two
objectids up with a `Nodes().Filter(...).First()` query. `First` is not intercepted, so that lookup
goes to PostgreSQL. BloodHound then asks:

```go
tx.Relationships().Filter(query.And(
    query.Equals(query.StartID(), startID),
    query.Equals(query.EndID(),   endID),
    query.KindIn(query.Relationship(), kinds...),   // optional
)).FetchAllShortestPaths(...)
```

`recognize.FromCriteria` ([`criteria.go`](internal/engine/recognize/criteria.go)) accepts exactly
this shape: a conjunction of `id(s) = x`, `id(e) = y` and at most one kind filter on the
relationship. A kind filter that names no kinds is declined: DAWGS renders it as
`e0.kind_id = any (array []::int2[])`, an empty kind array, which matches no edge, while the engine
reads an empty kind list as "every kind". (BloodHound's pathfinding endpoint rejects an empty kind
list itself, so this guards other callers.) On PostgreSQL, DAWGS renders it as an `allShortestPaths`
pattern with an unbounded range, capped at 15 steps by DAWGS v0.x and not at all by v1.0. Because
this is always a single start/end pair, PostgreSQL's two `allShortestPaths` answers
([§2.6](#26-cypher-and-how-dawgs-translates-it)) coincide, and BloodTrail searches in the per-pair
mode. A builder question with several starts or ends is not recognized and goes to PostgreSQL.

### 9.2 The serving steps

`servePathQuery` ([`engine.go`](internal/engine/engine.go)) runs six steps:

1. **Gate** ([§8.1](#81-the-serving-gate-and-the-two-states)), including the multi-graph check.
   Under DAWGS v1.0, a read in an explicit transaction below `REPEATABLE READ` declines
   (`shortest_semantics`, [§5.4](#54-the-read-side)): PostgreSQL refuses the search there.
2. **Resolve the endpoints.** Database ids map to dense ids through `View.Dense`. An id the view
   does not know is *dropped*, which can only make the answer smaller, never larger.
3. **Check for a shared endpoint.** PostgreSQL's shortest-path functions raise SQLSTATE 22023
   when, without an explicit `s <> t` (BloodHound's pathfinding request has none), a start node is
   also an end node and the search can take a first step out of it. BloodTrail declines
   (`self_endpoint`) whenever the two sets share a node that has an outgoing edge of *any* kind
   (`traverse.SelfEndpointConflict`). That condition covers every case PostgreSQL rejects, so on the
   pathfinding and builder paths BloodTrail never answers a query PostgreSQL would refuse with
   this error (Cypher's `shortestPath`, whose PostgreSQL error depends on the query plan, is covered
   in [§11.7](#117-executing-the-pattern); DAWGS v1.0's traversal budget, which BloodTrail does not
   apply, in [Section 19](#19-limitations)); it may occasionally decline one PostgreSQL would have
   answered. Under DAWGS v1.0 any shared node declines, outgoing edge or not
   (`traverse.EndpointsIntersect`): v1.0.2 refuses every such pair, and v1.0.0's answer for a node
   without one (nothing) is what PostgreSQL gives the declined call.
4. **Build an edge-kind mask**: a bit vector over kind ids. No kind filter at all means every kind.
   The mask is sized from the view's `MaxKindID`, which includes kinds first introduced by segments.
5. **Search** (`traverse.AllShortestPaths`, [§9.3](#93-the-search-strategies)), with BloodHound's
   own per-transaction memory limit (`GraphQueryMemoryLimit`) as the memory budget, and the
   request's context, which the search itself checks ([§9.4](#94-limits-and-engineering-details)).
6. **Complete the answer** from PostgreSQL ([§8.4](#84-completing-the-answer)).

A served call logs `bloodtrail: path engine served` at Info level.

### 9.3 The search strategies

Searches always walk **outbound**, from starts to ends. Searching backward over the reverse CSR is
an internal technique; the paths returned always run start → end. `AllShortestPaths` chooses one of
four strategies, in this order:

| Strategy | Used when | How it works |
|---|---|---|
| **A: pair by pair** | Both ends constrained, and starts × ends ≤ `PairBudget` (4,096 by default) | A bidirectional search for each (start, end) pair |
| **B: from the small side** | One end constrained to at most `SideBudget` (16 by default) nodes | One full BFS from each of those nodes, run in parallel on up to one goroutine per CPU core, then a sequential, ordered merge |
| **D: level by level** | One path per pair (`shortestPath`), at least one end constrained, and a work limit set (Cypher only) | From each node of the smaller constrained end, a BFS one level deeper per round, stopping at `Limit` (below) |
| **C: decline** | Anything else | PostgreSQL answers (`too_large`) |

BloodHound's pathfinding asks about one start and one end, so it always uses strategy A. The Cypher
interpreter may raise both budgets for a single query when its own remaining work budget
([§11.9](#119-budgets)) comfortably covers the extra searches; this matters on small graphs. The
two budgets only choose a strategy; for a Cypher query, what bounds the strategy that runs is the
work limit ([§9.4](#94-limits-and-engineering-details)).

**Strategy A, phase 1: find the distance.** A forward search from the start and a backward search
from the end alternate; each step expands whichever frontier is currently smaller, by one whole
ring. When one side reaches a node the other side has already settled, a candidate distance
`D = forward + backward` is recorded. The search stops once the rings explored on both sides add up
to the best candidate (or to the depth limit), because any shorter path would already have been
found by then.

**Strategy A, phase 2: list every shortest path without storing predecessors.** With the distance D
known, the engine runs two more searches, both capped at D: distances *from* the start (`df`) and
distances *to* the end (`db`). An edge `u → w` of an allowed kind lies on some shortest path exactly
when

```
df[w] == df[u] + 1    and    db[w] == D − df[w]
```

A depth-first walk from the start that follows only such edges produces every shortest path exactly
once for each distinct choice of edge kind, so two parallel edges of different allowed kinds give
two paths, as in PostgreSQL. The set of all shortest paths is never stored; it is regenerated on the
fly from the two distance arrays.

**Strategy B** runs one full BFS from each small-side node and records the distances. The merge then
walks starts and ends in ascending order and, for each pair that was reached, lists paths by
following strictly decreasing distances. That walk cannot loop, so it needs no "visited" set. The
merge is sequential, so the output order, and where a `LIMIT` cuts it, never depends on which
goroutine finished first.

**Modes.** There are three, one for each answer PostgreSQL can give
([§2.6](#26-cypher-and-how-dawgs-translates-it)):

- **one per pair** (`ModeOne`, Cypher `shortestPath`): one shortest path for every connected (start,
  end) pair, however long;
- **all, per pair** (`ModeAllPerPair`): every shortest path of every connected pair, each at its own
  length. The pathfinding page uses it, and so does Cypher `allShortestPaths` when DAWGS's
  translation resolves pairs one by one, as it does for every `allShortestPaths` the engine
  serves under DAWGS v1.0;
- **all, overall shortest** (`ModeAll`): every path whose length equals the shortest length of any
  pair; a pair whose own shortest path is longer contributes nothing. This is Cypher
  `allShortestPaths` in every other case under DAWGS v0.x.

With a single start/end pair, the two "all" modes give the same answer. With several, the difference
is easy to see on a small graph, where four starts lie at three distances from one end:

```
r0 → i1 → i2 → t9    (3 hops)
r4 → i5 → t9         (2 hops)
r6 → t9              (1 hop)
r7 → t9              (1 hop)
```

`shortestPath` from the four starts to `t9` returns four paths, one per start. `allShortestPaths`
with kind-only endpoints returns only `r6 → t9` and `r7 → t9`, the paths of the overall shortest
length; restricted to `r0` and `r4` by a property condition on the start alone, it returns only
`r4 → i5 → t9`. With an `IN` condition on the starts and an equality on the end
(`s.name IN ['r0', 'r4', 'r6', 'r7']`, `e.name = 't9'`), which makes DAWGS use a pair filter, it
returns all four starts' paths, each at its own length. Under DAWGS v1.0 every one of these
`allShortestPaths` queries returns each start's paths at its own length: all four, or `r0`'s and
`r4`'s. The integration suite checks each of these answers against PostgreSQL.

The strategies meet pairs in (start, end) order, not in order of length, so the overall-shortest
mode keeps a running best length (`shortestLevel`): a pair shorter than every earlier one discards
the paths collected so far and starts again at the new length, and strategy A stops each later
pair's search at the best length found so far, since a longer pair can only be rejected. For the
same reason, reaching `Limit` does not end the scan, because a later pair may still be shorter. Only
a full result of one-hop paths, which nothing can beat, stops it early.

**Strategy D** (`strategyLevels`, [`levels.go`](internal/engine/traverse/levels.go)) exists for the
shape strategies A and B cannot take: a `shortestPath` from every node, or from hundreds of
thousands of users, to a few hundred or a few thousand ends. Three of BloodHound's pre-built queries
are that shape ([Section 19](#19-limitations)). Neither end fits the side budget, and a full BFS
from each of 141 ends would cost 1.8 times the work budget on a graph of a million nodes. Strategy D
searches from the smaller constrained end, one node at a time, with a single distance buffer. Round
*d* runs, for every node of that end still expanding, in ascending order, a BFS capped at *d* hops
(`bfsFromFrontier`), and emits one path for each node first found at exactly depth *d* that belongs
to the other end. A node whose search ran out before depth *d* drops out of later rounds. The
strategy stops as soon as it holds `Limit` paths, in the middle of a round if need be.

So under a `LIMIT` the answer is every pair nearer than the depth where the limit is reached, plus
as many pairs at that depth as fit. Where DAWGS v0.x searches with `unidirectional_sp_harness`, as
it does for the three pre-built queries, that is the part of its answer the harness fixes when it
takes the `LIMIT` ([§2.6](#26-cypher-and-how-dawgs-translates-it)); depth is symmetric, so this
holds whichever end either search starts from. Where it searches pair by pair instead (both ends
carry a property or id condition), and under v1.0, whose `LIMIT` keeps arbitrary pairs, it is an
answer the `LIMIT` contract allows: as many rows as PostgreSQL returns, each a row of its unlimited
answer ([Section 19](#19-limitations)). Without a `LIMIT`, every pair within the depth bound is
returned. Each pair's path comes from the same enumeration over the same distances as strategy B's,
so the two strategies choose the same path for every pair. Rounds repeat the shallower levels, which
costs at most the deepest round times its depth and far less when the searches widen as they go.
When the other end is every node, as in those three queries, every node a search reaches is a pair,
so a `LIMIT` of 1,000 is met once the searches together have reached about that many nodes, plus the
rest of the level the last one was in. The work limit bounds the rest, and the strategy runs only
when one is set. A query whose `Limit` is the interpreter's own row cap rather than a `LIMIT` of its
own (`Query.LimitIsCap`) declines as soon as one level shows the pairs found would reach it, before
their paths are built. A Cypher query a strategy served names it on its served log line
(`strategy=pairs`, `small_side` or `levels`; `traverse.Strategy`, `AllShortestPathsReported`); the
interpreter serves at most one shortest-path pattern per query
([§11.3](#113-what-the-planner-accepts)), and a query without one names no strategy.

**Order.** `Limit` caps the total. Strategies A and B order results by (start, end) dense id;
strategy D orders them by depth, then by the node it searched from, then in the order its search
found them. A node is never reported as a path to itself, matching BloodHound's own filter.

### 9.4 Limits and engineering details

- **Depth.** A search stops at the query's hop bound (`Query.MaxDepth`), which every engine caller
  sets from the DAWGS dialect (`Dialect.ExpansionDepthCap`): without an explicit limit, 15 steps
  under DAWGS v0.x, as DAWGS stops there, and no limit under v1.0, which has none (PostgreSQL cuts
  such a search short only at its traversal budget, which BloodTrail does not apply,
  [Section 19](#19-limitations)). (`traverse.MaxDepth`, 15, is only the default for a caller that
  leaves the bound unset, which the engine never does.) Distances are stored in one signed byte per
  node, which keeps each search buffer at 5 bytes per node (about 24 MB at 5 million nodes; strategy
  A uses three), so no search goes deeper than 127 steps (`MaxRepresentableDepth`). A larger bound —
  every search without an explicit upper bound under v1.0, or a Cypher `shortestPath` with an
  explicit upper bound above 127 — is searched to 127 steps, and the query is *refused* and passed
  to PostgreSQL only if the search was still going at step 127: nodes were left there to expand and,
  for a single pair, no path had been found, or, for strategy D, its `Limit` had not been reached.
  Builder pathfinding logs that refusal as `too_large`; the Cypher interpreter, which reads every
  refusal of the search as over budget, logs `budget`. A search that runs out of nodes first was
  never limited by the byte, so its answer is exact. A wrapped distance is never risked: when that
  happened in the past, one strategy pruned at the first step and the other emitted paths starting
  at unrelated nodes.
- **Reusable buffers.** Each search needs a few buffers as large as the node count. They come from a
  `sync.Pool` instead of being allocated fresh, because the allocation and zeroing of multi-megabyte
  buffers had landed inside exactly the hub-heavy queries. A buffer is "cleared" in constant time by
  bumping an epoch counter: a node's entry counts only if its mark equals the current epoch. When
  the counter wraps around, the marks are cleared for real, because epoch 0 would match a fresh
  buffer's zeros.
- **Memory budget.** Each path produced is charged `12 × nodes + 48` bytes against the request's
  memory limit; exceeding it declines the query (`memory_limit`). When the overall-shortest mode
  discards the paths collected so far because a shorter pair turned up, their charge is released
  too, and the memory itself is released with it.

  What a limit expressed in those accounted bytes costs in real heap was measured, since a charge
  that understates reality turns the 1 GiB `GraphQueryMemoryLimit` BloodHound hands down into a
  larger commitment than it looks. An enumeration used to allocate 2.5–7 times its charge and hold
  up to 4 times it resident at the peak. Each path was two freshly allocated slices inside a `Path`
  appended to a growing `[]Path`, and Go grows a slice past 256 elements by a quarter at a time, so
  reaching a million paths allocated about five times the final array and discarded four of them —
  240 bytes of garbage against a 48-byte charge — on top of a fresh copy of the partial path at
  every step of the walk. Three shapes, enumerated directly: 20,000 paths of 3 nodes allocated
  6.90× their charge (4.19× of it still resident at the peak), 64,000 of 5 nodes 3.34× (1.42×),
  8,192 of 15 nodes 2.55× (1.92×).

  The paths are now bump-allocated into fixed-size chunks and the `[]Path` is built once, exactly
  sized, with each path's nodes and kinds aliasing the chunk they already sit in; the walk itself
  carries a stack of (node, kind, depth) frames rather than a copy of the partial path. The same
  three shapes allocate **1.29×, 0.81× and 0.66×** of their charge, and peak heap now tracks those
  figures rather than towering over them — the garbage is gone, not merely collected sooner. So the
  charge is now at or slightly above reality for ordinary path lengths, and the residual 1.29× is
  one extreme: a single node whose whole fan-out is one hop from the target puts every one of those
  paths on the search stack at once, and that stack's own growth is what is left. Two caveats on
  the honest side: a query returning only a handful of paths pays a few hundred bytes of chunk
  floor the charge does not cover, and the charge still covers only the search's own output —
  what the Cypher interpreter then converts each path into is governed by the live-row budget
  ([§11.9](#119-budgets)), not by this one, and is the larger figure of the two
  ([§11.7](#117-executing-the-pattern)).

  Strategy B's search buffers are charged against the same limit, as a reservation taken
  before they are allocated and kept across that release, since discarding paths does not free
  them: it holds one buffer per small-side node, 5 bytes per node of the whole snapshot each,
  from its parallel fan-out until its merge finishes. A query whose buffers alone do not fit
  declines (`too_large`) rather than allocating them. Nothing accounted for that set before, and
  a caller that raises `SideBudget` from its own work budget ([§11.9](#119-budgets)) scales it:
  at the interpreter's default work budget, up to roughly 1.3 GB on a sparse graph. A caller can
  also cap the reservation on its own (`Query.ScratchLimit`), which the interpreter does because
  it sizes the memory limit for output, by path length, and the buffers do not grow with path
  length ([§11.7](#117-executing-the-pattern)).

  The reservation is `5 × node count × small-side size` bytes, so two numbers follow for a very
  large graph. At the default `SideBudget` of 16 it reaches a 1 GiB `GraphQueryMemoryLimit` at
  about 13.4M nodes, past which a pathfinding query that would have taken strategy B declines
  (`too_large`) and goes to PostgreSQL. And because the reservation counts towards the same
  limit as the paths, a strategy-B query's room for output is that much smaller than before —
  at 5M nodes and `SideBudget` 16, about 380 MB of a 1 GiB limit. Both are the safe direction
  (decline, not allocate), and both move with the limit, which is BloodHound's own per-transaction
  setting. Strategy D holds a single buffer whatever the number of nodes it searches from, reserved
  the same way.
- **Reading adjacency.** Searches read a node's edges as array slices (`View.OutSlices` /
  `InSlices`, [§6.5](#65-the-view-a-base-plus-deltas)) rather than through a callback. A comment in
  the code records that routing the loop through a helper that took a callback made the common path
  40% slower (37 ms → 52 ms on the same pre-built query).
- **Work limit.** `Query.WorkLimit` bounds the work a search does, in the unit of the Cypher
  interpreter's work budget ([§11.9](#119-budgets)): one per node expanded plus one per adjacency
  slot inspected there, one per node an enumeration pops, one per pair strategy A considers and one
  per distance lookup a merge makes. A search past it stops at its next check (the end of a BFS
  level or of a pair, or every 1,024 units of an enumeration or a merge) and fails (`ErrWorkLimit`);
  `AllShortestPathsCounted` reports the work done either way. The interpreter passes the work its
  query has left and charges what the search reports. Builder pathfinding passes no limit, as it has
  no work budget, so strategy D, which only this limit bounds, never runs for it. Strategy D charges
  its BFS levels, one unit per node of each level it reads off, and its enumeration. The pair and
  side budgets do not bound work, only which strategy runs: a pair costs up to three whole-graph
  searches (the bidirectional search, then a search from each end capped at the distance). Before
  the limit, nothing a search did reached the interpreter's budget, and strategy A at its default of
  4,096 pairs could walk hundreds of times that budget on a large graph and still answer.
- **Cancellation inside the search.** `Query.Ctx` carries the request's context into the search:
  `AllShortestPaths` refuses to start once it is done, and a search already running stops at its
  next check — once per (root, terminal) pair in strategy A, once per small-side BFS run in strategy
  B, once per node searched from per round in strategy D, and every 1,024 steps of a merge phase's
  walk over an endpoint set. There is deliberately no check per node or per edge: that is the
  steady-state overlay read path, so the granularity bounds a cancelled search at one full BFS
  instead.

**Code.** [`traverse.go`](internal/engine/traverse/traverse.go): `AllShortestPaths`,
`AllShortestPathsCounted`, `AllShortestPathsReported`, `Report`, `Strategy`, `Query`, `Mode`
(`ModeOne`, `ModeAllPerPair`, `ModeAll`), `shortestLevel`, `Endpoint`, `MaxDepth`,
`MaxRepresentableDepth`, `PairBudget`, `SideBudget`, `strategyPairs`, `strategySmallSide`,
`cancelCheck`, `memBudget`, `searchWork`, `workTally`, `ErrWorkLimit`, `SelfEndpointConflict`,
`EndpointsIntersect`, the scratch pool. [`levels.go`](internal/engine/traverse/levels.go):
`strategyLevels`. [`bfs.go`](internal/engine/traverse/bfs.go): `bfsFrom`, `bfsFromFrontier`,
`pairShortest`, `pairEnumerate`, `enumerate`, `frame`.
[`pathsink.go`](internal/engine/traverse/pathsink.go): `pathSink`.
[`engine.go`](internal/engine/engine.go): `TryAllShortestPaths`, `servePathQuery`, `convertMode`,
`resolveEndpoint`, `buildKindMask`. [`hydrate.go`](internal/engine/hydrate.go): `readPathRows`.

---

## 10. Query-builder serving

Entity panels, analysis and tagging ask BloodHound's database many small structural questions
through the query builder: "how many users are there?", "which `MemberOf` edges end at group 42?",
"list the members of this group". BloodTrail recognizes a fixed set of these question shapes and
answers them directly from the replica, without the Cypher interpreter.

### 10.1 Recognized shapes

**Node questions** (`recognize.FromNodeCriteria`). The filter must be a conjunction (possibly
nested) whose every part is either:

- a **kind matcher** on the node variable. Builder calls `query.Kind`/`query.KindIn` mean "has *any*
  of these kinds" (PostgreSQL's array-overlap `&&`), while a Cypher `:Label` means "has *all*"
  (`@>`). Each matcher stays a separate constraint, because `Kind(A) AND Kind(B)` is not
  `KindIn(A, B)`;
- **`id(n) = x`** or **`id(n) IN [...]`**. Id conditions are intersected. An id above the
  largest `int8` (a negative id converted to `graph.ID`) declines the question, here and in a
  relationship or shortest-path question alike: PostgreSQL's query cannot even be sent with it.

Anything else declines the whole question: a property comparison, a negation, a disjunction, another
variable, or an empty kind list (which PostgreSQL treats as "matches nothing"). The engine also
declines a question with no kind condition at all (`no_kind_constraint`), because it computes the
answer by starting from kind bitsets; BloodHound's code pairs id filters with a kind filter, so this
costs nothing in practice. The operations served are `Count`, `FetchIDs` (ids in ascending order)
and `FetchKinds` (id plus kinds, with every kind name resolved in one batch before streaming
begins).

**Relationship questions** (`recognize.FromRelCriteria`). The parts may be at most **one** kind
matcher on the relationship (a second one declines), any number of kind matchers on the start or end
node, and `id` equality or `IN` on the start or end node. A single `Filter` that imposes no
condition at all is also served, as a full scan; a builder with no `Filter` call is not. The
operations served are `Count`, `FetchIDs`, `FetchTriples` (id, start, end) and `FetchKinds` (triple
plus kind).

**Row projections** (`recognize.FromReturning` with `Relationships().Query`). DAWGS's own helper
code asks for three exact row shapes, and BloodTrail serves all three:

- `[id(s), id(e)]`, one row per edge: `container.FetchDirectedGraph`, which BloodHound's analysis
  uses to build an in-memory membership graph;
- `[id(e), labels(e), id(r), type(r)]` and its mirror `[id(s), labels(s), id(r), type(r)]`: one
  traversal step (outbound or inbound) for DAWGS's traversal helper (`traversal.LightweightDriver`),
  ordered by edge id ascending and anchored to one endpoint's id.

The edge-id ordering is served only when one endpoint is pinned by id (`unsupported_order`
otherwise), because an unanchored ordered scan could be the whole edge set.

### 10.2 Execution

Every builder entry point first passes the gate of [§8.1](#81-the-serving-gate-and-the-two-states)
(`serveGate`), the multi-graph check included. Every entry point also declines a request whose
context is already done, so the question goes to PostgreSQL and the caller gets PostgreSQL's own
error; the counts compute their answer inline without consulting it again, while the
cursor-returning reads stop mid-stream through `channels.Submit` and the row projections at a
1,024-row check of their own ([§5.4](#54-the-read-side)).

Node questions become **bitset arithmetic** on the per-kind bitsets
([`serve_builder.go`](internal/engine/serve_builder.go)): union for "any of", intersection for "all
of" and between constraints, then intersection with the id set. Unknown ids are simply absent from
the set.

Relationship questions become a **scan** whose starting side is chosen by what is pinned:

| Pinned by id | Scan |
|---|---|
| start only | Forward from the start set |
| end only | Backward (reverse CSR) from the end set |
| both | From whichever set is smaller, testing the other side per edge |
| neither | Forward through every edge |

For each edge slot, the scan tests the edge-kind mask, the far endpoint's id set and the far
endpoint's kind constraint. With no segments it reads `OutTargets`, `OutKinds` and `OutEdgeIDs`
directly (and for reverse scans the edge id through `InEdgeIdx`); on an overlay it reads the view's
merged adjacency.

Results stream to the caller through a small buffered cursor (256 rows), or for row projections
through a result that reads the arrays as the caller advances. The wrapper always closes served
cursors, so an early-returning caller cannot leave the feeding goroutine behind.

Relationship kind listings and the step rows name kinds, so their kind names are resolved once, up
front (`resolveSelectedKindNames`), from the view's kind table first
([§8.4](#84-completing-the-answer)). Only the kind ids the view's kind table names are resolved:
PostgreSQL's kind ids have gaps (an insert of a kind that already exists draws an id from the
sequence and discards it), and DAWGS's mapper fails on an id that names no kind. A kind table that
does not name the view's highest kind id, the one inconsistency that can be checked without a scan,
declines the query (`error`) rather than serve kinds without names.

### 10.3 What is deliberately not served

Property conditions and property projections on the builder path always go to PostgreSQL, even
though the replica holds node properties; only the Cypher interpreter uses them. So do `First` and
`Fetch` (which return whole entities with properties), any `OrderBy`/`Offset`/`Limit` other than the
edge-id paging order, and any builder with more than one chained `Filter`.

**Code.** [`internal/engine/recognize`](internal/engine/recognize): `FromCriteria`,
`FromNodeCriteria`, `FromRelCriteria`, `FromReturning`, `OrderIsEdgeIDAscending`.
[`serve_builder.go`](internal/engine/serve_builder.go): `TryNodeCount`, `TryNodeFetchIDs`,
`TryNodeFetchKinds`, `TryRelCount`, `TryRelFetchIDs`, `TryRelFetchTriples`, `TryRelFetchKinds`,
`TryRelQueryRows`, `serveGate`, `resolveNodeSpec`, `resolveRelSpec`, `newRelScanIter`,
`selectKindIDs`, `resolveSelectedKindNames`.
[`rowresult.go`](internal/engine/rowresult.go): the cursors and row results.

---

## 11. The Cypher interpreter

[`internal/engine/interpret`](internal/engine/interpret) (about 20,100 lines) plans and executes a
large subset of Cypher directly against a view. It backs `POST /api/v2/graphs/cypher`: every
pre-built and selector query in BloodHound's UI, and the queries users type.

### 11.1 From text to answer

`Engine.TryCypher` ([`engine.go`](internal/engine/engine.go)) takes a query through these steps; any
of them can decline:

1. `BLOODTRAIL_ENGINE=off`, or an unrecognised DAWGS version → `disabled`; an engine whose
   dialect the startup self-check rejected, or with no known dialect → `dialect`.
2. A non-empty parameter map → `params`. BloodHound's Cypher endpoint always sends an empty one.
3. **Parse** with DAWGS's own parser (`frontend.ParseCypher`), the same one the PostgreSQL driver
   uses; a parse failure → `unsupported`, and so is a text holding a NUL byte, which PostgreSQL
   accepts in no statement and no parameter.
4. No view yet → `no_snapshot`.
5. **Plan** (`interpret.Plan`): check that the query is a shape the interpreter handles and decide
   how to run it; otherwise → `unsupported`.
6. The database holds more than one populated graph → `multi_graph`. Under DAWGS v0.x
   PostgreSQL's reads span every graph there, while the replica holds only the default one; v1.0
   scopes them to one graph, and the engine declines all the same
   ([§8.1](#81-the-serving-gate-and-the-two-states)).
7. **Translate gate**: DAWGS's real SQL translator must accept the query, and its SQL must be free
   of the mistakes the gate knows → otherwise `translate_gate`
   ([§11.10](#1110-the-translate-gate)). For a query with an `allShortestPaths`
   pattern, the same translation must also show which of PostgreSQL's answers applies →
   otherwise `shortest_semantics` ([§11.7](#117-executing-the-pattern)). Under DAWGS v1.0, a query
   whose text names a shortest path, in a read transaction PostgreSQL refuses shortest paths in, is
   `shortest_semantics` too ([§5.4](#54-the-read-side)).
8. The engine is in FALLBACK → `fallback`. Then, for a query naming an edge kind the view does not
   hold, PostgreSQL must confirm that no such kind exists → otherwise `unknown_kind`
   ([§11.11](#1111-edge-kinds-postgresql-does-not-know)).
9. **Execute** under budgets and the request's context (`interpret.Execute`,
   [§11.9](#119-budgets)); an execution error maps to a decline reason (`budget`, `collation`,
   `self_endpoint`, `unsupported`, `panic`, `error`; a cancelled request is `error`).
10. Fetch edge properties from PostgreSQL ([§8.4](#84-completing-the-answer)).
11. Build the result rows, all of them, under a panic guard.

The planner turns the syntax tree into a small internal plan: a `Query` with one or two `Part`s (one
per `WITH` stage), the projection, ordering, `SKIP`/`LIMIT`, compiled regular expressions, and an
optional grouping stage for `RETURN` aggregates. Each `Part` holds its pattern steps, a
`NodeConstraint` per node variable (kinds, ids, an objectid, pushed-down conditions and pre-computed
candidate sets), its `WHERE` expression, its `WITH` clause, and an optional `OPTIONAL MATCH` part.

Planning is not purely syntactic: to choose where to start a pattern, the planner asks the view how
large candidate sets are and what shape property values have
([§11.5](#115-turning-conditions-into-index-lookups)). The same view is then used for execution.

The executor **computes the entire answer before returning any of it**. If anything goes wrong on
any row (a value of a type the query cannot handle the way PostgreSQL would, a budget exceeded), the
whole query is declined. That rule is what lets the planner accept constructs whose validity depends
on the data: a bad row can cost time, never produce a wrong answer.

### 11.2 Matching DAWGS's semantics

The goal is to return exactly what BloodHound would have received from PostgreSQL. That is not
always what the Cypher specification says, because DAWGS's SQL translation has its own behaviour
([§2.6](#26-cypher-and-how-dawgs-translates-it)). BloodTrail reproduces that behaviour where it can,
and declines where it cannot.

**Values.** A property value is one of: absent, JSON null, text, number, boolean, list, object (the
shapes Go's JSON decoder produces, plus the absent/null distinction). All numbers are
double-precision floats internally. At the output boundary, BloodTrail restores the integer types
PostgreSQL would report: `id(...)` comes back as a 64-bit integer, `size(...)` as a 32-bit integer,
`COUNT` results as 64-bit integers, and `coalesce(n.x, 0)` (an integer default) as a 64-bit integer
(DAWGS v1.0 changes `size()` and `coalesce()`, below). Where a `RETURN` item would carry an
integer or exact-decimal type in PostgreSQL that BloodTrail does not reproduce, the query declines:
integer arithmetic, numeric literals, arithmetic over float literals alone (`1.5 * 2.0` is an exact
decimal in PostgreSQL), and
`datetime().epochseconds`/`.epochmillis`, which PostgreSQL returns as exact decimals with fractional
seconds. Arithmetic in `RETURN` is served only when it is built from properties and float literals,
with at least one of each, which PostgreSQL computes in double precision just as BloodTrail does.

**Values under DAWGS v1.0.** v1.0 decodes `jsonb` with its own codec, which types a number by its
spelling: an integer (no `.`, `e` or `E`) is a 64-bit integer, or an error if it does not fit one
(below), and anything else a float. It also no longer decodes a text value a second time when the
text looks like JSON. Under the `v1` dialect BloodTrail applies the same rules where a value leaves
the engine ([`values_v1.go`](internal/engine/values_v1.go)); the replica and the interpreter keep
their floats.

- **A property read in `RETURN`** is a `jsonb` column. A number in it, inside lists and objects too,
  comes back as a 64-bit integer when its value is integral and its canonical spelling is within the
  64-bit range (`normalizeNumbersV1`; beyond that range, a float, below). That agrees with v1.0's
  spelling rule because every number served there is stored in its canonical spelling, which for an
  integral value has no `.` or exponent ([§6.2](#62-node-properties); the planner declines the
  rest), and the integer is read from that spelling, as v1.0 reads it: past 2⁵³ the shortest
  spelling of a `float64` can stop short of its value, so the `float64` 2⁶³−1024 is stored and
  returned as 9223372036854775000, not as 9223372036854774784 (`normalizeNumberV1`). A text value
  stays text, even `"[1]"`.
- **A node returned whole**, alone or on a path, has its lists and objects decoded from their
  stored JSON text by spelling, as v1.0 does (`decodeJSONV1`): `[5.0]` holds the float 5 and
  `[9007199254740993]` that exact integer. A node holding a number stored in a non-canonical
  spelling as a value declines (`number_spelling`): v1.0 returns 9007199254740993 exactly, and the
  replica holds only its `float64`. Text with no number in it skips the spelling decoder, since
  there is nothing for it to type: an empty list, which nearly every user carries, costs nothing,
  and a list of text one plain decode. Each scalar number is typed as the bag is read, once. So a
  node costs fewer allocations to return under v1.0 than under v0.x.
- **Arithmetic in `RETURN`** is `float8` in PostgreSQL, so an integral result stays a float.
- **An object column** follows v1.0's mapper: an object with an integer `id`, an empty `kind_ids`
  list and a `properties` object is a node (`mapJSONNodeCompositeV1`), and a list of them under
  `nodes` makes a path of those nodes (`mapJSONPathCompositeV1`).
- **An integer beyond 64 bits** fails the whole query in v1.0 ("JSON integer outside signed 64-bit
  range"). BloodTrail returns it as a float, as DAWGS v0.x did ([Section 19](#19-limitations)).
  What counts is the stored spelling: −2⁶³ is stored as −9223372036854776000, its canonical
  spelling, which is beyond the 64-bit range, so it too comes back as a float (BloodTrail returned
  the integer −9223372036854775808 for it before it read the spelling).
- **`size()`** of a property is `cypher_size(...)::int8` in v1.0, so it comes back as a 64-bit
  integer, not v0.x's 32-bit one (`projectionValueKindsAs`). `cypher_size` also answers null for a
  JSON null and a character count for a text value, where v0.x fails both, and BloodTrail serves
  both (`cypherSizeV1`; a character is a Unicode code point, as in PostgreSQL). A number, a
  boolean or an object is PostgreSQL's error `22023`, and declines.
- **`coalesce()`** is `jsonb` in v1.0: absent and JSON-null arguments drop out, and the first one
  left is the answer as stored, with no cast to the literal default's type (`evalCoalesceV1`).
  `RETURN coalesce(n.x, 'none')` is the number 0 for `x = 0`, not v0.x's text `"0"`, and a list
  or object is served as one, where v0.x declines it. The same value is what a condition
  compares: `=` is `jsonb` equality, `<` and its siblings are `cypher_compare`, and a text
  operator reads it behind the text check of [§2.6](#26-cypher-and-how-dawgs-translates-it).
  Arithmetic over it declines: v1.0 computes it with `cypher_arithmetic` from the runtime values
  (comparisons table below). One answer declines: an integral float default such as `2.0`, which
  v1.0 returns as the float 2 and BloodTrail cannot tell from the integer 2.

Under the `legacy` dialect none of this applies, and every number is a float as before.

**Arithmetic in conditions** follows the type PostgreSQL gives each step (`sqlnum.go`). DAWGS prints
an integer literal as written, which PostgreSQL types as a 32-bit integer (`int4`) when it fits and
a 64-bit one (`int8`) otherwise, and folds a minus sign into the constant (`-2147483648` is an
`int4`). DAWGS v0.x prints a float literal without a trailing `.0`, so `2.0` is the integer `2`,
and a literal with a fraction (`0.1`) is an exact decimal (`numeric`). `size()` is an `int4` in
v0.x, `id()` an `int8`, `datetime()`'s epoch accessors an exact decimal, and a property is typed by
the cast DAWGS gives it from its partner (`n.p + 1`, and under DAWGS v0.x `n.p < 5`, below). DAWGS
v1.0 keeps the `.0` (`2.0` is an exact decimal) and makes `size()` an `int8`; `sqlnum.go` gives
both their v0.x types under either dialect, which under v1.0 can only decline more (an `int4` step
overflows where v1.0's wider type would not), never answer differently. Compared with a property,
a float literal beside an integer operand is refused by both versions' translators
(`n.x = id(n) + 2.0`), so the translate gate declines it under either dialect. A step over two
types takes the wider: `float8` over `numeric` over `int8` over `int4`. Integer steps are computed
exactly, and a result outside `int4` for two `int4` operands is PostgreSQL's "integer out of range",
so the query declines. PostgreSQL computes a step over literals and `WITH` constants while it plans
the statement, so `90 * 24 * 60 * 60 * 1000` fails whether or not a row reaches it; the planner
computes those steps too and declines at plan time (`constantStepsServed`). Any integer beyond 2⁵³,
which a `float64` cannot hold exactly, also declines, in a literal, a result or a cast. A cast of a
stored *number* declines from 2⁵³ itself: the decode has already rounded it, so that `float64` could
equally have been 2⁵³+1, two values PostgreSQL's cast separates. A cast of stored *text* is never
rounded, so it serves 2⁵³ exactly and declines only past it. Double-precision steps decline where
PostgreSQL raises an overflow, underflow or division-by-zero error. What the evaluator does not
reproduce declines at plan time: `/` anywhere but in double precision (integer division truncates,
exact-decimal division is exact), `%` in every form, and exact-decimal arithmetic over a fractional
literal (`0.1 + 0.2 = 0.3` is true in PostgreSQL). Literal-only arithmetic such as `1.5 * 2.0` is
therefore exact decimal in a condition too, and declines there as well. Only double precision has a
negative zero: the text `'-0'` cast to it is one, while a minus sign over an integer or
exact-decimal zero gives plain zero.

**A `WITH` constant left of a function call** takes the call's type. DAWGS infers no type for a
`WITH` alias, nor for a sign or arithmetic over aliases alone, and casts it to the type of a
`size()` or, under v0.x, an integer `coalesce()` on its right: after `WITH 1.5 AS k`, the test
`k = size(n.l)` is `(k)::int = …`, which PostgreSQL rounds to 2, and `WITH 3000000000 AS k` is out of
range for v0.x's `int4`. The planner knows the value of every `WITH` constant and serves the shape
only when that is a whole number in range, which the cast leaves alone (`aliasCastServed`). The cast
is made in comparisons and in arithmetic; v1.0 orders a bare alias (`k < size(n.l)`) as `float8`,
which keeps the fraction and is served. On the right of the call (`size(n.l) = k`) an alias keeps
its value under both versions.

**Numbers the replica cannot spell back.** A property that holds a number stored in a spelling its
`float64` does not reproduce ([§6.2](#62-node-properties)) declines in any read: as a condition, a
returned value, a grouping key, an `ORDER BY` key, inside `IN` or `coalesce`, or as text. Two such
numbers, 9007199254740992 and 9007199254740993, are one `float64`, so `DISTINCT`, grouping and joins
would merge them; and PostgreSQL reads `1.0` as the text `'1.0'`, which its integer cast rejects.
The decline is deliberately broad (even `RETURN n.p` declines), and such properties are rare.

**Comparisons**, operator by operator:

| Operator | PostgreSQL, via DAWGS | BloodTrail |
|---|---|---|
| `n.p = 'text'` | True only if the stored value is text and equal | Same: a stored number is never equal to text; absent → unknown |
| `n.p = 5` | Direct `jsonb` equality: 5 equals 5.0; a different type is simply not equal | Same |
| `5 = n.p` (a number or boolean literal on the left) | The property's text is parsed as JSON: the text `'5'` equals 5, and the text `'abc'` fails the query | Declined at plan time |
| `n.p = ['a', 'b']`, `n.p = [1, 2]` | The stored list's elements are taken as text (`jsonb_to_text_array`), cast to the literal list's type, and compared in order; a stored value that is not a list is an error, and a stored JSON `null` gives unknown | Same; a nested list or object element, a failed cast, or a stored value that is neither a list nor `null` declines |
| `n.p = []` | `jsonb` equality with the empty list, except that a stored JSON `null` gives unknown | Same |
| `n.p = 'CN=' + n.q` (text concatenation) | Plain text comparison with the property's text, without the text-type check | Same: the number 5 equals the text `'5'` |
| `n.p = -5`, `n.p = (5)`, `n.p = 5+0` | A text-then-cast route with different null and error behaviour | Declined at plan time |
| `n.p < 5`, `n.p > 5.0` (DAWGS v0.x) | The property's text is cast to the type DAWGS infers for the other side: `int8` next to an integer literal or `id()`, `float8` next to a float literal, `int4` next to `size()`, `numeric` next to `datetime()`'s accessors | Same cast: the text `"7"` satisfies `n.p > 5`. A value the cast would reject (`"abc"`, `7.5` against an integer literal, a value outside `int4` next to `size()`) makes PostgreSQL fail the query, also when the other side is unknown (the `size()` of an absent list), so BloodTrail declines |
| `n.p < n.q`, `n.p < 'b'` (DAWGS v0.x) | Raw `jsonb` ordering, or text collation | Declined at plan time |
| `n.p < 5`, `n.p < n.q`, `n.p < 'b'`, `(n.p) < 5`, `n.p < days` (DAWGS v1.0) | `cypher_compare` on the stored JSON values ([§2.6](#26-cypher-and-how-dawgs-translates-it)): numbers by value, text byte by byte, `false` before `true`, lists element by element; unknown across types, for a JSON `null`, an object or an absent value | The function, transcribed (`cypherCompare`): the text `"7"` does not satisfy `n.p > 5`, and no stored type makes the comparison decline; a number stored in a spelling the replica cannot spell back still declines, as in any read (above). Served when every side is a node's property, a `coalesce()` over node properties and literals (`evalCoalesceV1` gives the value the function compares), a text, boolean or `null` literal, or a number expression (`5`, `id(n)`, `size(n.l)`, a numeric `WITH` alias, arithmetic over those); a relationship's property, arithmetic over a property, a list literal or a property carried through `WITH` declines |
| `n.p STARTS WITH 'x'`, `ENDS WITH`, `CONTAINS` (a plain property, DAWGS v0.x) | `LIKE` over the property's text, with `_`, `%` and `\` in the literal escaped, so the literal matches only itself; under `NOT`, DAWGS rewrites `n.p` as `coalesce(n.p, '')` | Text values are matched literally; absent → unknown; under `NOT`, an absent value is treated as empty text; **any non-text value declines** (BloodTrail does not imitate PostgreSQL's text rendering for these operators) |
| The same operators on any other text value, with a literal (DAWGS v0.x): `toLower(n.name) STARTS WITH 'a_b'`, `coalesce(n.tags, '') CONTAINS 'admin_tier_0'` | `LIKE` with the literal unescaped: `_` matches any one character, `%` any run of characters, `\` escapes the next character; no rewrite under `NOT` | The same `LIKE` matching (the pattern is compiled once per query into an equivalent regular expression); a pattern PostgreSQL rejects (one ending in a lone backslash) declines; under `NOT`, an absent value stays unknown; non-text values decline |
| `=~` (DAWGS v0.x) | A regular expression over the property's text; no rewrite under `NOT` | Text values are matched; absent → unknown, under `NOT` too; non-text values decline |
| `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `=~` (DAWGS v1.0) | The literal of `STARTS WITH`, `ENDS WITH` and `CONTAINS` is escaped, whatever the left side, and a regular expression is passed as written; a property, a `coalesce()` or another `jsonb` value is read only behind a text check, so a non-text value, a JSON `null` or an absent value gives unknown; `NOT` negates the result plainly | The same (`stringPredicateV1`): text values are matched literally, and over a property or a `coalesce()` everything else is unknown, so no stored type declines there; a text-typed left side such as `toLower(n.p)` still declines over a non-text value (BloodTrail does not imitate `lower()` of a number's text). A `STARTS WITH`/`ENDS WITH`/`CONTAINS` literal ending in a lone backslash is served (it is escaped); a regular expression with any backslash still declines (`PgRegexCompatible`, below) |
| `n.p IN ['a', 'b']` | The property's text is compared | Same for text, number and boolean values: the number `12345` matches `'12345'`. A stored list or object equals no element (PostgreSQL's text for it starts with `[` or `{`); if an element itself starts with `[` or `{`, the query declines |
| `n.p IN [1, 2]` | The property's text is cast to the list's number type, a 64-bit integer for an integer list: the text `'1'` matches 1, while `'1.0'`, `1.5`, `true` or a list is an error | The same cast: the text `'1'` matches 1, and every value the cast rejects declines. A number stored as `1.0` declines as well (above) |
| `'x' IN n.list` | Every list element is converted to text and cast to the literal's type first (`jsonb_to_text_array`) | Same, element by element; one element that cannot be cast declines, and the left side must be a text or number literal |
| `coalesce(n.a, 'default') ...` (DAWGS v0.x) | Each property's text, cast to the type of the literal default | Same; arguments must be properties or literals of one type, and a failed cast declines |
| `coalesce(n.a, n.b) = 1` (no literal argument, DAWGS v0.x) | The call takes the type of what it is compared with: the chosen property's text is cast to the literal's type | Same cast, and a value the cast rejects declines. Inside `IN`, compared with anything but a literal or a text value, or under `IS NULL`, the call declines |
| `coalesce(...) = ...`, `coalesce(...) < ...` (DAWGS v1.0) | `jsonb`: the first argument that is neither absent nor a JSON `null`, as stored; `=` is `jsonb` equality and `<` is `cypher_compare`. Arithmetic over it is `cypher_arithmetic`, computed from the runtime values: two integers divide as integers and overflow with an error, a text partner concatenates under `+` and fails otherwise, and the result takes no sign and no `IN` list | `=` and `<` the same (`evalCoalesceV1`). Arithmetic over it declines (`coalesceArithmeticV1`): the evaluator types each step when the query is planned, as v0.x does, which gave `coalesce(n.x, 0.5) / 2` as 1.5 over a stored 3 where PostgreSQL answers 1 |
| `n.p = n.q`, `n.p <> n.q` (two plain properties) | v0.x: `jsonb` equality, in which a JSON `null` equals a JSON `null`; v1.0: `nullif(..., 'null')` of each side, so a JSON `null` on either side gives unknown | Same, per dialect (`nullifPropertyV1`); the hash join over such a condition skips a JSON `null` under v1.0 too |
| Two node variables, `a = b` | Identity | Identity (not property-map equality, which would equate distinct nodes with identical properties). A node or relationship variable is compared only with another of its own kind or with `null`; anything else declines (below) |

Between two expressions that are not plain properties, `=` and `<>` are served only when PostgreSQL
gives both sides the same kind of SQL value: text with text (`toLower(n.name) = 'admin'`), a number
with a number (`size(n.spn) = 2`), a boolean with a boolean. PostgreSQL either rejects a mixed pair
or converts one side, so `id(n) = 'a'` or `toLower(n.name) = 1` declines. A plain property is served
against a literal, another plain property (compared as `jsonb` values; under DAWGS v1.0 a JSON
`null` on either side gives unknown) or a text concatenation, and against nothing else:
`n.p = id(n)` or `n.p = toLower(m.q)` declines. A node or relationship variable is a value of its
own kind in DAWGS's SQL (a composite row), comparable only with another of the same kind or with
`null`: `n <> 5` has no operator in PostgreSQL, and `n <> 'a'` makes it read the text as a
composite, which it refuses.

**Regular expressions.** PostgreSQL's `.` matches a newline; Go's does not by default, so patterns
are compiled with the `(?s)` flag. DAWGS v0.x doubles every backslash in a pattern applied to a
property (v1.0 passes the pattern as written), and PostgreSQL's inline-flag syntax differs from
Go's, so a pattern containing any backslash, or any inline flag group other than a leading `(?i)` or
a plain non-capturing group `(?:`, is declined at plan time (`PgRegexCompatible`). So are the
constructs the two dialects read differently: POSIX bracket constructs (`[[:alpha:]]` follows the
database's locale in PostgreSQL, where it matches `é`, and is ASCII in Go; `[[.a.]]` and `[[=a=]]`
do not exist in Go); a range followed by `-` and another member in a bracket expression
(`[a-z0-9-.]`, `[A-Z0-9-_]`), which PostgreSQL rejects as an invalid range and Go reads with a
literal `-` (`pgBracketEnd`); a repetition bound PostgreSQL rejects or reads differently (above 255,
unclosed as in `a{1`, or zero-padded as in `a{01}`, a bound in PostgreSQL and literal text in Go); a
quantifier directly after `^` or `$` (`^*a`, which Go accepts and PostgreSQL rejects); a repetition
bound on a group with an anchor in it (`(^|$){100}`), which PostgreSQL can give up on as too complex
(`repeatsAnAnchor`); and, under `(?i)`, any non-ASCII text in the pattern, because PostgreSQL matches a character only against the
pattern character's own upper and lower case, while Go uses Unicode's whole case-folding set (σ also
matches ς). For an ASCII pattern under `(?i)` the one remaining difference is in two subject
characters, the Kelvin sign and the long s, which Go folds onto `k` and `s` and PostgreSQL does not;
the matcher replaces them in the subject before matching (`pgFoldSubject`), so it answers as
PostgreSQL does. It does so exactly for the patterns that start with `(?i)`: Go marks a class like
`[Dd]` as case-folding in any pattern, so its own marks do not tell. Go's regular-expression engine (RE2) also rejects some PostgreSQL constructs
outright; such patterns fail to compile and are declined. The subject must have a text type in
PostgreSQL: over arithmetic, or a function that returns a number or a list (`(n.v + 1) =~ 'a'`,
`id(n) =~ '1'`), PostgreSQL raises an error, so the planner declines such a query. A plain property
always has a text type there, and a stored number or list is matched against its JSON text;
BloodTrail does not imitate that text, so it declines when it meets such a value. Under DAWGS v1.0
such a value makes the match unknown instead (the text check of
[§2.6](#26-cypher-and-how-dawgs-translates-it)), which BloodTrail serves.

**Logic and nulls.** Conditions use SQL's three-valued logic: FALSE dominates AND, TRUE dominates
OR, `NOT unknown` is unknown, and a comparison with a `null` literal on either side is unknown
(`null <> 0` is unknown). `IS NULL` treats absent and JSON null alike. It is served only on a plain
property (`n.p IS NULL`): for any other operand, DAWGS v0.x leaves the test out of the SQL, so
`WHERE id(n) IS NULL` returns every row in PostgreSQL, and BloodTrail declines it (v1.0 keeps the
test, and BloodTrail declines it there too). `XOR` declines too: DAWGS writes it as SQL's `!=`. In
v0.x the operands go in without parentheses, a syntax error between two comparisons, and two
properties compare as `jsonb` values, which counts a JSON null as a value. v1.0 adds the
parentheses but compares two properties by their `->>` text, so `'1'` differs from `'true'`, and a
property beside a boolean literal compares text with a boolean, which PostgreSQL rejects. A value
standing alone as a condition must be one DAWGS gives the boolean type: a plain property, which it
casts (`WHERE n.enabled`, `WHERE NOT n.enabled`), a boolean or `null` literal, or a `coalesce()`
with a boolean default (`boolTypedPredicateTerm`). PostgreSQL rejects anything else while it
analyses the statement (`42804`), so `WHERE (n.enabled)` (the parentheses keep the property text),
`WHERE 1`, `WHERE n`, `WHERE id(n)` and `WHERE toLower(n.name)` decline, even where no candidate
would reach the condition. DAWGS v1.0 casts every plain property standing as a condition. v0.x
casts one in three places only. The first is a condition of its own: the whole `WHERE`, or one
operand of the `WHERE`'s own `AND` outside parentheses, which v0.x splits into separate conditions
-- but only until a `WHERE` whose whole condition is an `OR` outside parentheses has been
translated (`WHERE n.v = 1 OR n.w = 2`, `WHERE NOT n.a OR n.b`). Its translator keeps one count of
open `OR`s for the whole query and does not count that `OR` back down, so every later `WHERE` --
in a later `MATCH`, an `OPTIONAL MATCH` or after a `WITH` -- has its top-level `AND` kept whole,
as in the third case (`legacyWhereOpensOr`). Later means in the order v0.x translates the clauses,
which is not always the written one: its optimizer moves the more selective of neighbouring `MATCH`
clauses ahead (`MATCH (x {objectid: 'S-1'})` ahead of `MATCH (n:User)`) where the variables they
share allow it, so BloodTrail runs that optimizer rule on a copy of the query and reads the clauses
in its order (`translationOrder`). The second is directly under `NOT`. The third is
inside an `AND` or `OR` kept whole, where a property is cast only when the operand paired with it
is boolean to DAWGS: another `AND`/`OR`, a `NOT`, a kind test, a boolean literal or `coalesce()`,
or a comparison by `=`, `<`, `<=`, `>`, `>=`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS` or
`IS [NOT] NULL`. `=~` is not, and neither is `<>`, except a property against a text literal
(`n.p <> 'x'`), which DAWGS rewrites into an `OR`. A longer chain is nested to the right and each
operand paired with the rest, so in `n.a OR n.b OR n.c` only `n.a` is cast. `n.a OR n.b`,
`(n.a AND n.b)`, `n.a OR n.p =~ 'x'`, `n.a OR n.p <> n.q`, `n.a OR null`, and
`MATCH (n) WHERE n.v = 1 OR n.w = 2 MATCH (m) WHERE m.a AND m.b` leave a property text, and under
the `legacy` dialect they decline (`legacyWheresCast`, `legacyPropertiesCast`). An `OR` after an
earlier top-level `AND` does not raise the count; BloodTrail treats it as if it did, which only
declines more.

**Kind tests.** On a node, `n:A:B` means "has every one of these kinds", as DAWGS writes it
(`kind_ids @> array[A, B]`). On a relationship, which has exactly one kind, every DAWGS release
writes `r:A:B` as `kind_id = any(array[A, B])`, "has either kind", and BloodTrail follows it
(`evalKindMatcher`).

**Names.** Output columns are named the way PostgreSQL reports them: DAWGS v0.x writes aliases
without quotes and PostgreSQL folds unquoted names to lower case, so `RETURN count(u) AS Total`
yields a column `total`, and keeps the first 63 bytes of a longer name, cut at a character boundary
(`pgColumnName`). An unaliased property lookup is named `?column?`, an unaliased count
`count`. The same folding makes `ORDER BY X` ambiguous in PostgreSQL when two `RETURN` aliases
differ only in case, so that declines (`orderByNameMisresolved`, below). v1.0 quotes such an alias
and its `ORDER BY` reference, so the query is not ambiguous there, and under v1.0 it is served
(`orderByNamesV1`).

DAWGS v1.0 names every column itself (`translateProjectionItem`). An alias keeps its case
(`Total`), and a backticked alias is decoded (`` `object id` `` is `object id`). An unaliased item
is named by its own Cypher text as DAWGS's Cypher printer writes it: `n.name`, `(n.name)`,
`count(distinct n)`, `COUNT(u)`, `toLower(n.name)`, `coalesce(n.x, 'none')`. PostgreSQL keeps the
first 63 bytes of a longer name. Under the `v1` dialect the planner names columns this way
(`v1RawColumnName`, `PGColumnNameV1`), so it also serves unaliased function calls, which the
`legacy` planner declines. The engine then reads the names back from the query's translation
(`translatedColumnNames`), because an optimizer rewrite can name a column differently: v1.0's
count shortcut turns `MATCH (n:User) RETURN count(n)` into a bare `count(*)`, which PostgreSQL
names `count`. If the names cannot be read, the query declines (`column_names`).

**Collation.** Text is never ordered by the database's collation locally; any comparison or
`ORDER BY` whose result depends on it is declined ([§2.6](#26-cypher-and-how-dawgs-translates-it)).
DAWGS v1.0's `<`, `<=`, `>` and `>=` compare text under the `"C"` collation, byte by byte, which
Go's own string order reproduces, so under the `v1` dialect they are served.

**Case mapping.** `toLower()` and `toUpper()` map with Go's tables only where the database's own
`lower()` and `upper()` are known to agree ([§2.6](#26-cypher-and-how-dawgs-translates-it)). Once,
with the startup self-check, the engine reads the database's locale provider, ctype, encoding and C
library version, and asks PostgreSQL to map the ASCII alphabet, a sample of letters from a dozen
scripts, and to match ASCII letters with `(?i)` (`checkCaseMapping`). The verdict
(`interpret.CaseMapping`) is one of three:

- **unicode**: a libc UTF-8 ctype for English (`en_US.utf8` and the like) on glibc 2.35 to 2.41,
  which maps the sample as Go does. A mapping is served when its argument holds only characters
  Unicode 14.0 assigned, none of them one of the four whose mapping changed since, and Go's result
  holds only characters 14.0 assigned (`caseMappingServed`). Every table involved -- glibc 2.35 to
  2.41 (Unicode 14.0 to 16.0) and the Go release that built the engine (Unicode 15.0 in Go 1.26,
  17.0 in Go 1.27) -- maps every other 14.0 character the same way: from Unicode 14.0 to 17.0,
  upper and lower alike, only U+019B, U+0264, U+A7D3 and U+A7D5 changed, each gaining an uppercase
  assigned later. Compared with PostgreSQL 18 on glibc 2.41 over every code point, Go 1.26 maps 54
  characters differently and Go 1.27 56, all of them refused this way. A Go release with tables
  older than Unicode 14.0 would serve ASCII only.
- **ascii**: any other database whose ASCII letters map as in Go: the `C` ctype, ICU, the builtin
  provider, other locales, and any C library the check cannot vet, which includes one it cannot
  read a version for -- PostgreSQL 14 (`pg_database_collation_actual_version` arrived in 15), the
  `C.UTF-8` ctype (which PostgreSQL gives no version) and the alpine images (musl). A mapping is
  served only when its argument is ASCII.
- **none**: a database whose ASCII letters map or match differently (a Turkic locale), or the
  check could not be completed (it logs a warning): a query that maps case anywhere, `(?i)`
  included, declines before it runs, for the life of the process.

The check runs in the self-check's confirming run, after the dialect probes have passed and before
the dialect is confirmed, so nothing is served before its verdict is in
([§5.2](#52-registration-and-open)). A check PostgreSQL could not answer for a moment
(`transientProbeError`, as for a probe) decides nothing: the run counts as one that could not run,
and the self-check runs again. Should the check still fail that way on the self-check's last
attempt, the dialect is confirmed anyway with the verdict **none**, since the ctype decides only
case mapping; any other failure gives **none** at once.

A mapping outside the verdict fails the query with `ErrCaseMapping`, a collation refusal, and the
query declines with reason `collation`. Only values the interpreter actually maps are checked, so
ASCII data is served under the first two verdicts whatever else the graph holds.

Some shapes are refused at plan time only because DAWGS's translation behaves in a way that cannot
be reproduced exactly:

| Shape | Why it goes to PostgreSQL |
|---|---|
| Chained comparison, `1 < n.x < 5` | Cypher reads it as a conjunction; DAWGS emits left-associative SQL, which PostgreSQL evaluates differently or rejects |
| A list literal containing `null` or a boolean, or mixing text with numbers | DAWGS renders a list as a one-type PostgreSQL array and cannot translate these |
| A list inside an `IN` list (`n.p IN [[1]]`); a text value `IN` a number list or the reverse (`id(n) IN ['1']`); `IN` something that is not a list (`'a' IN (n.p)`) | PostgreSQL flattens the nested list, or rejects the comparison |
| A list literal with an element that is not a literal, other than a signed number (`n.p IN [x, 3]` with `x` a `WITH` alias, `n.p IN [1, 1 + 1]`, `n.p IN [size(n.l)]`) | DAWGS types the array from its literal elements and casts the rest, or turns the whole test into `false` |
| `/` outside double precision (`n.x / 2`, `size(n.l) / 2.0`); `%` in any form; exact-decimal arithmetic over a fractional literal (`0.1 + 0.2 = 0.3`) | Integer division truncates and exact decimals are exact, which the evaluator does not reproduce; `%` has no double-precision form at all. `n.x / 2.0` (a property next to a float literal, so double precision) is served |
| `n.a + n.b` (two properties) | PostgreSQL treats it as text concatenation |
| Two properties combined with `-`, `*`, `/` or `%` (`n.a * n.b`) | Text times text: PostgreSQL rejects it |
| A signed property, `-n.p` | DAWGS converts the property to a boolean, which PostgreSQL cannot negate |
| Integer arithmetic, a numeric literal, arithmetic over float literals alone, or `datetime().epochseconds`/`.epochmillis` in `RETURN` | PostgreSQL returns integer or exact-decimal (`numeric`) columns |
| `5 = n.p`, `true = n.p` (a number or boolean literal left of a property) | DAWGS v0.x parses the property's text as JSON; v1.0 compares the stored `jsonb` value, and BloodTrail declines the shape under both versions |
| A property in parentheses in `=`/`<>`, in `<`/`>` against a number, or in arithmetic: `(n.p) = 1`, `(n.p) < 5`, `(n.p) + 1` | The parentheses keep it text: against a number that is an error, and `=`/`<>` would compare text instead of JSON values. Under DAWGS v1.0, `(n.p) < 5` is `cypher_compare` like `n.p < 5` and is served |
| A property compared with a bare `WITH` alias: `n.p = x`, `n.p < days`; a property in arithmetic with one: `n.p * x`, `n.p + x` | DAWGS compares the property's text with the alias's column, and leaves the property text in arithmetic (`text * integer`, which PostgreSQL rejects). So it does beside a sign or arithmetic over aliases alone, `n.p < -days` or `n.p < days * secs`. A literal or a function in the arithmetic gives it a type, and it is served, as in the pre-built `n.lastlogontimestamp < (datetime().epochseconds - (inactive_days * 86400))`, and so is `n.p * (x * 1)`. Under DAWGS v1.0, `n.p < days` and `n.p < days * secs` with numeric aliases are `cypher_compare` and are served |
| Arithmetic over an operand that is no number: a text constant (`WITH 'a' AS k … k + 1`), a boolean, a node, a list (`labels(n) + 1`, and `'a' + ['b']`); a sign or an operator over nulls alone (`-(null)`) | PostgreSQL has no such operator, or cannot choose one, and rejects the statement while analysing it, whatever the data (`numericOperand`) |
| `=`/`<>` between a property and a function or arithmetic result (`n.p = id(n)`), or between two values of different SQL types (`id(n) = 'a'`, `toLower(n.name) = 1`) | PostgreSQL converts one side or rejects the comparison |
| A node or relationship variable compared with a scalar or a list: `n <> 5`, `n = 'a'`, `n IN [1, 2]`, `n <> size(n.p)` | PostgreSQL has no operator between a composite and a number (42883), cannot read the text as a composite (0A000), or cannot cast the composite (42846) |
| The variable of a relationship with a range where a relationship belongs: `MATCH (a)-[r:R*1..]->(b) RETURN type(r)`, `id(r)`, `r:R`, `r <> s` | The variable names the list of the path's relationships, which PostgreSQL cannot use as one: it rejects the statement while analysing it, even where no relationship has the kind (`symEdgeList`). Only a condition on `r` alone, in the `WHERE` of its own clause, does DAWGS apply to each relationship of the path, and BloodTrail declines that too. `RETURN r`, `WITH r`, `count(r)` and `RETURN p` are served |
| `labels(n)` or `split(...)` compared with `=`/`<>` | DAWGS compares the call's array with the other side: against a single value, PostgreSQL fails the query ("malformed array literal"); against a list, it compares two arrays in order, which the evaluator does not reproduce |
| `coalesce(n.a, n.b)` (no literal argument) inside `IN`, compared with anything but a literal or a text value, under `IS NULL`, in arithmetic other than text concatenation, or under a sign | DAWGS v0.x types the call by its surroundings; inside `IN` it becomes the constant `false`, and under a sign or next to another such call it stays text. v1.0 types it `jsonb`, and its translator rejects it inside `IN` against a list |
| A property in parentheses as an argument of `size()`, or of a `coalesce()` with a number or boolean literal (`size((n.l))`, `coalesce((n.p), 2)`; DAWGS v0.x) | v0.x casts a plain property there and leaves this one text, which PostgreSQL rejects whatever the data (`42883`, `42804`). v1.0 casts neither, and both are served |
| `=` or `<>` between a `coalesce()` and decimal arithmetic over a property (`n.a + 0.2 = coalesce(n.b, 0)`; DAWGS v1.0) | v1.0 compares the two as `jsonb` and casts the computed `float8` to `numeric` first, which keeps 15 significant digits: `0.1 + 0.2` equals a stored `0.3`, and `1700000000.123456 * 1.0` no longer equals itself (`roundedBesideCoalesceV1`) |
| Any `coalesce()` `IN` a list that is not empty (DAWGS v1.0) | v1.0's translator rejects `coalesce(n.a, 1) IN [1, 2]`, and PostgreSQL rejects `(coalesce(n.a, 1)) IN [1, 2]`, which compares `jsonb` with the list's elements |
| `STARTS WITH`, `ENDS WITH` or `CONTAINS` followed by `[]` or by a bare `id()` (DAWGS v0.x) | The empty list has no type in v0.x's SQL (`42P18`), and `id(n)` is written `n0.id`, which no `FROM` clause carries once a later clause follows (`42P01`) |
| `x IS NULL`/`IS NOT NULL` where `x` is not a plain property | DAWGS v0.x drops the test (every row passes); v1.0 keeps it, but BloodTrail declines the shape under both versions |
| `XOR` | DAWGS writes it as `!=` |
| `STARTS WITH`, `ENDS WITH`, `CONTAINS` or `=~` on an expression whose SQL type is not text: arithmetic, `id()`, `size()`, `labels()`, `split()` (`(n.v + 1) STARTS WITH 'a'`) | PostgreSQL has no such operator for numbers or arrays |
| `toLower()`, `toUpper()` or either argument of `split()` with a SQL type other than text: a number, a boolean, a node, a list, `id()`, a numeric `coalesce()` or `WITH` alias (`toLower(id(n))`, `toUpper(true)`, `split(n.p, 1)`) | DAWGS calls `lower()`, `upper()` and `string_to_array()`, which PostgreSQL has for text only: it rejects the statement while analysing it (`42883`), whatever the data |
| A `LIKE` pattern ([§2.6](#26-cypher-and-how-dawgs-translates-it)) that ends in a lone backslash (DAWGS v0.x; v1.0 escapes every literal) | PostgreSQL rejects it ("LIKE pattern must not end with escape character") |
| A `null` or boolean `WITH` constant | PostgreSQL types the column by the literal; nulls and boolean comparisons would differ |
| A `WITH` that carries only constants after a `MATCH` (`MATCH (n) WITH 60 AS d RETURN d`) | DAWGS computes it once, not once per matched row |
| An undirected relationship after the first step of a pattern, or between a node and itself (`(a)-->(b)--(c)`, `(a)--(a)`) | DAWGS v0.x does not exclude the node the pattern arrived from; v1.0 matches both with its first-step rule, but BloodTrail declines them under both versions |
| A variable-length step that a fixed step follows, with a `WHERE` condition naming two of its root, relationship and end and nothing bound after it (`MATCH (s)-[:R*1..2]->(g)-[:T]->(d) WHERE s = g`; DAWGS v0.x only) | v0.x drops the condition from its SQL: the expansion leaves it for the next step, which consumes it as its left node's condition and writes that only for a pattern's first step. v1.0 keeps it, and the engine answers as v1.0 does, so it is declined under the `legacy` dialect and served under `v1` (`expansionSuffixDiverges`). DAWGS splits only a `WHERE`'s top-level `AND`, not one in parentheses (v0.x sometimes not even that: `wholeWheres`, below); a condition that also names a node of the fixed steps stays served, unless it names it only in `d.v IN []`, a constant to DAWGS. The steps count in the order DAWGS walks them, so this row and the next also read a pattern DAWGS may walk from its last node in that order (`gapClause.mayReverse`) |
| A variable-length step whose two ends are both already bound, followed by a fixed suffix: one or more directed steps without a range, up to the first step with a range (exact or not) or an undirected one (`MATCH (r:Root), (b:Mid) MATCH (r)-[:E*0..16]->(b)-[:S]->(h)`; the end may be the start node itself, bound by the step before, as in `(a)-->(b)-[:E*1..2]->(b)-[:S]->(h)`) | DAWGS joins the end to the earlier result from inside its recursive CTE, which cannot see it: `missing FROM-clause entry` (42P01), whatever the data (`boundSuffixFails`). v1.0 does so too, except for a suffix of three or more such steps whose path, relationships or nodes the query uses elsewhere, which it lowers without that join and which is served under `v1`. Not declined by this rule: a fresh start node (DAWGS walks from the bound end instead and answers) and a next step with a range (no suffix to lower). An undirected next step, and an `OPTIONAL MATCH` pattern of two or more steps, never reach it: other plan rules decline both (the undirected-relationship row of this table; [§11.3](#113-what-the-planner-accepts)) |
| A `shortestPath` or `allShortestPaths` whose `WHERE` has a condition over both ends, or over the path, before an `OPTIONAL MATCH` (`MATCH shortestPath((s)-[:R*1..]->(t:A)) WHERE s <> t OPTIONAL MATCH (t)-[:S]->(x)`) | DAWGS applies such a condition after the search, in the next `SELECT` with a place for it, which is the `OPTIONAL MATCH`'s: a pair that fails it comes back with an empty `x` instead of being dropped (`shortestConditionReachesOptional`). A condition on one end is part of the search and stays served |
| `MATCH (s:A) MATCH (s:B)-[:R*1..2]->(t) WITH s, count(t) AS c RETURN s, c ORDER BY c DESC LIMIT 10`, or the same with `t` written `s` (DAWGS v0.x only) | v0.x's aggregate-count rewrite filters the sources by the first `MATCH` alone, so `:B` (or `t = s`) is lost; v1.0 refuses the rewrite there. A label the first `MATCH` already requires changes nothing and stays served |
| A `RETURN` or `WITH` item aliased with the name of a binding it does not project, and that name used again later in the projection or in the `ORDER BY` (`RETURN g.v AS g ORDER BY g.v`, `RETURN g.name AS u, count(u) AS c`; DAWGS v1.0 only) | v1.0 reads the later use through the alias's own identifier, which no `FROM` clause carries: `order by (i0.properties -> 'v')`, 42P01 (or 42703), raised while PostgreSQL analyses the statement, whatever the data, so it is the translation that fails (`shadowedBindingReferencedV1`). v0.x keeps the binding, and the query is served under `legacy` |
| Under DAWGS v0.x, a `MATCH` translated after one whose `WHERE` is an `OR` outside parentheses (`MATCH (x) WHERE x.v = 1 OR x.v = 2 MATCH (s)-[:R*1..2]->(g)-[:T]->(d) WHERE s.v = 99 AND g.v = 99`), when its own `WHERE`, read as one condition, meets a rule of this table | v0.x splits an `AND` only outside every `OR`, and it never counts itself out of that first one, so it splits no later `AND` (`wholeWheres`). The condition above is then one over `s` and `g`, and v0.x drops it (`droppedAfterExpansion`). Parentheses around the `OR`, or a top-level `AND` in an earlier clause, prevent it, and those are served. Earlier and later are v0.x's order, which puts the more selective clause first, so the clause with the `OR` can also be the one written last (`translationOrder`) |
| Two `AND`ed conditions that hold pattern predicates and name different variables outside them (`WHERE (n.v = 5 OR (n)-[:A]->()) AND NOT (n)-[:B]->()`) | DAWGS puts the first condition inside the subquery of the second predicate, under its `NOT` or `OR` (`conjunctMovesIntoPredicate`). `n.v = 5 AND NOT (n)-[:B]->()` and predicates alone are served |
| A shortest path with an `AND` in parentheses over both ends (`WHERE (s:User AND t:Group)`), with a condition on one end beside another on it that holds a pattern predicate (`s:User AND (s.v = 1 OR (s)-->())`), or with two pattern predicates, unless the query says `s <> t` and the second-written end has a further condition; under DAWGS v0.x, `allShortestPaths` with such parentheses in any case | DAWGS applies these conditions after the search, which so starts from more nodes: one that is both ends raises 22023, an end left without a condition loses paths ([§11.3](#113-what-the-planner-accepts)), and v0.x's `allShortestPaths` stops at another length (`searchEndUnfiltered`, `endFilterWaits`) |
| A clause that starts with one variable-length step from a bound node to a new, filtered one, and has a condition on earlier bindings alone or on none (`MATCH (b) MATCH (b)-[:R*1..]->(c:C) WHERE c.v = 2 AND b.v = 1`; `c.v IN []` is a constant), a label or property map on an earlier node in a later pattern of the clause included (`MATCH (a) MATCH (b) MATCH (b)-[:R*1..]->(c:C), (a:A)-->(d) WHERE c.v = 2`) | DAWGS walks from `c` and joins `b` inside its recursive CTE, which cannot see the earlier result: 42P01 (`boundRootReversed`) |
| A condition over both ends of a variable-length step and a node or relationship bound before it (`(a)-->(b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3`), or after it in a pattern DAWGS may walk from its last node (`(a)-[:R*1..]->(b)-->(c {v: 3})`, `gapClause.reversed`; the rules of these rows look at both orders) | The condition names `a` by a table that is not in that `SELECT`: 42P01 (`endsAndEarlierNodeCompared`). v1.0 answers when a fixed step follows in the order walked, and it is served there |
| A variable-length step, a suffix of two directed steps without a range (v0.x: two or more), and a condition comparing a suffix node past the first with an earlier one (`(a)-[:R*1..]->(b)-->(c)-->(d) WHERE d <> a`) | DAWGS tests the suffix inside the expansion too, where the condition names a result that does not exist yet: 42P01 (`secondSuffixNodeCompared`) |
| `id(a)` in an ordered comparison with a property, or in any comparison with a `coalesce()` of one, anywhere but in the step that binds `a` (`MATCH (a) MATCH (b) WHERE b.v > id(a)`; DAWGS v1.0 only) | v1.0 wraps the id in a cast its column rewrite does not look into: 42P01 (`idComparedAfterItsStep`). `id(a) + 1` is rewritten and served, and the text operators write no such cast |
| `id(a) IN [...]` in a `MATCH` after the one that binds `a`, when `a` is a node of a pattern with a relationship and nothing else in the query part uses it or its path (`MATCH ()-->(a) MATCH (b) WHERE id(a) IN [1, 2] RETURN b`; DAWGS v1.0 only) | v1.0 carries such a node as its bare id, takes that column for the node itself left of an `IN`, and writes the constant `false`, or for `IN []` an array without a type (42P18) (`carriedIDInList`). The same condition in the clause that binds `a`, `id(a) = 1`, and a query that also returns or filters `a` are served |
| A shortest path with a condition over both ends, or any `MATCH` with a condition that names a variable beside a pattern predicate (`WHERE a.v = 1 OR (a)-->()`), and `collect()` in the `WITH` after it | DAWGS leaves the condition for the query's last `SELECT`, where its nodes are not: 42P01 (`collects`) |
| `WHERE null` in a clause that starts with a variable-length step whose start has no condition | Where DAWGS walks from the other end, the `null` becomes the walk's untyped stop condition, which PostgreSQL rejects (42804) (`nullFilterReversed`) |
| `ORDER BY` a text value | Collation |
| `ORDER BY (n.p)`, a property in parentheses | DAWGS sorts it by the property's text, where 10 comes before 9, and `ORDER BY n.p` by the stored value. `ORDER BY (n).p` is the latter and is served |
| `RETURN DISTINCT … ORDER BY` a key that is not returned | PostgreSQL rejects it ("for SELECT DISTINCT, ORDER BY expressions must appear in select list") |
| `ORDER BY x` where `x` is both a `RETURN` alias and a variable the query binds (a node, relationship or path, or a carried `COUNT`, `COLLECT` or constant), unless that item is `x` itself; or where two `RETURN` aliases differ only in case (DAWGS v0.x); under v1.0, the same where `x` is a carried `COUNT`, or where the translation does not sort by the alias | DAWGS v0.x sorts by the bound variable, not the alias (so different rows survive a `LIMIT`, and PostgreSQL rejects `RETURN count(u) AS u ORDER BY u`), and PostgreSQL folds the two aliases to one ambiguous name. A path variable is in fact sorted by the alias; declining it too is deliberate. Declining two aliases that differ only in case is right for a path (`MATCH p = … RETURN p, g.v AS P ORDER BY p` is ambiguous in PostgreSQL, 42702) but an over-decline when the sorted name is a node, a relationship or a carried `COUNT`, `COLLECT` or constant that a bare `RETURN` item projects (`WITH g, count(u) AS c RETURN c, g.v AS C ORDER BY c`): DAWGS emits a qualified reference to the binding's own frame column there (`order by s0.i0`), so the fold never reaches PostgreSQL's name resolution and the query is answered (the same select list under `order by c` is 42702). DAWGS v1.0 quotes an alias that folding would change, so two aliases that differ only in case stay two names, and it sorts by the alias almost everywhere (`order by g`), which is how the engine sorts. Not everywhere: in `RETURN g.name AS name, id(u) AS g ORDER BY g` its scope keeps the node `g` (`order by s0.n1`). So under v1.0 BloodTrail serves these shapes when the query's translation sorts by the alias or by the expression written under it, and declines the rest (`sort_key`; `orderByNamesV1`, `translatedOrderFollowsAliases`). An alias over a carried `COUNT` declines there too: the engine sorts that name by the count, as v0.x does |
| `ORDER BY (x)`, an alias in parentheses (DAWGS v0.x), or a name in parentheses that is not a `RETURN` alias | DAWGS v0.x replaces only a bare name with the column, so `RETURN g.v AS gv ORDER BY (gv)` becomes `order by (i0)`, a column that does not exist. v1.0 sorts by the aliased expression, which BloodTrail serves once the translation shows it (`sort_key`) |
| `ORDER BY x` where `x` is a word PostgreSQL reserves (`select`, `table`, `group`, `user`, `left`, …); under DAWGS v1.0 only in lower case | DAWGS writes the name unquoted: a syntax error, or for `user`, `true` or `current_date`, a sort by a constant. v1.0 quotes a name with a capital (`Group`), which is then an ordinary column |
| A backquoted alias (`` AS `My Col` ``; DAWGS v0.x only) | v0.x passes the backquotes through, which is invalid SQL, so PostgreSQL rejects the query. v1.0 decodes the alias into a quoted name, and the query is served under `v1` |

Shapes whose mistake shows in the SQL itself are not in this table: the translate gate finds them
there ([§11.10](#1110-the-translate-gate)).

One known difference in values remains, in `datetime()`'s epoch accessors (`epochseconds`,
`epochmillis`) inside conditions, such as the pre-built
`n.lastlogontimestamp < (datetime().epochseconds - (inactive_days * 86400))`. BloodTrail reads the
BloodHound server's clock once, when execution starts, and uses whole seconds or milliseconds; a
delegated query reads PostgreSQL's `now()` on the database server, with fractional seconds. The
values can differ slightly, so a row very close to the boundary can land on different sides.
Returning an epoch accessor as a column is declined, because PostgreSQL returns an exact decimal
that BloodTrail does not reproduce.

### 11.3 What the planner accepts

The planner is **default-deny**: it accepts an explicit list of shapes and declines everything else.

- **Structure.** One `MATCH … RETURN`, or two stages joined by a single `WITH`. Several `MATCH`
  clauses and comma-separated patterns join on shared variables, except a pattern that is nothing
  but an already-bound node (`MATCH (n:A), (n)`, `MATCH (s)-->(t) MATCH (t)`, `OPTIONAL MATCH (u)`),
  which declines: DAWGS joins it to nothing (`from s0, node n1`), so PostgreSQL returns every row
  once per node in the graph. Any data-changing clause (`CREATE`, `MERGE`, `SET`, `DELETE`,
  `REMOVE`) declines: the interpreter is read-only. `UNWIND` declines.
- **Patterns.** Node kinds; inline literal property maps (`{name: 'x'}` becomes `n.name = 'x'`);
  edge kinds and alternations; directions; fixed and variable-length relationships; named paths
  (`p = …`). A path name may be bound once: a second pattern that assigns the same name, in the
  same `MATCH`, a later one or an `OPTIONAL MATCH`, declines, because DAWGS builds the path from the
  pattern that assigns it last and never joins the two. An inbound arrow is normalized to an
  outbound step with a "reversed" flag, so returned paths are flipped back to the written order.
  Undirected *variable-length* patterns decline (DAWGS rejects them).
  An undirected *fixed* step is served only as the first step of a pattern and
  between two different variables (`(a)--(b)`). DAWGS v0.x requires its two ends to differ, so a
  self-loop never matches it; v1.0 requires only that the edge join them in either direction, so a
  self-loop on `x` matches once, as (`x`, `x`), and BloodTrail follows the dialect (`adjacency`).
  Anywhere else, DAWGS v0.x does not exclude the node the pattern arrived from, so
  `(a)-->(b)--(c)` also returns rows with `c` equal to `b`, and `(a)--(a)` matches every edge
  touching `a`; both stay declined under v1.0 too. Relationship properties (`{…}` on an edge,
  `r.x`) decline, since the replica has no edge properties. A missing upper bound means the DAWGS
  dialect's cap (`Dialect.ExpansionDepthCap`): 15 steps under v0.x and none under v1.0. DAWGS v0.x
  reads `*k` as `*k..`, v1.0 as exactly `k` steps. An explicit upper bound is used as written,
  except zero (`*..0`, `*1..0`, `*0..0`), which declines: DAWGS v0.x's first expansion step emits
  the one-step rows without consulting the bound, and a shortest-path search with it returns
  nothing. DAWGS v1.0 stops that first step for an upper bound of zero, so under v1.0 exactly zero
  steps (`*0`, `*0..0`) is served on a plain pattern: one row per start node that also meets the
  pattern's far end, its path that one node (`buildStep`).
- **Shortest paths.** At most one `shortestPath`/`allShortestPaths` per query, as the only pattern
  of the query's first stage: nothing may be bound before it (no earlier pattern or `MATCH` clause,
  no `WITH` before it, not inside an `OPTIONAL MATCH`), and no pattern may follow it in its stage.
  DAWGS compiles the pattern into a call of its search functions, whose filters run as SQL text that
  cannot see the query's earlier parts: after an earlier binding, PostgreSQL fails with `42P01`
  ("missing FROM-clause entry"), or, after a `WITH`, answers only when DAWGS's selectivity model
  happens to start the search from the side that carries the join. (DAWGS v1.0.3 passes the ids of
  one earlier-bound endpoint in from outside, so PostgreSQL answers that shape there.) And DAWGS
  applies a later clause's conditions after the search has picked its paths, where BloodTrail would
  narrow the endpoints first. The minimum length must be 1, and the pattern's second-written
  endpoint must be constrained (by a kind, or a property or id condition): without a constraint
  there, DAWGS's end test becomes a test of whether the node the search starts from has an incoming
  edge of any kind (an outgoing one when it searches backwards), which drops the one-hop paths of
  every start without one. A condition that holds a pattern predicate (`WHERE (t)<-[:MemberOf]-()`)
  does not count, because DAWGS applies it after the search, together with every other condition on
  the same variables; nor does a test against an empty list (`NOT t.v IN []`), which DAWGS writes as
  a constant. A bare first-written endpoint is fine. An `allShortestPaths` query is served only when
  its DAWGS translation shows which of PostgreSQL's answers it gets
  ([§11.7](#117-executing-the-pattern)).
- **`OPTIONAL MATCH`.** One, as the last reading clause of a single-stage query or of the stage
  before a `WITH` (one after a `WITH` is declined when executed), after a mandatory `MATCH`, sharing
  at least one node variable with it. The optional pattern must be one pattern of one step, fixed or
  variable-length, and not a shortest path: DAWGS before v0.9.1 inner-joins every hop but the last,
  so a longer optional pattern drops rows a left join would keep. v0.9.1 left-joins the whole
  pattern, but every supported release before v9.9.0 ships the older form, and one engine serves
  them all. A fixed step between two nodes the mandatory part bound declines too: DAWGS joins the
  node table again with a condition that does not mention it, so each match comes back once per node
  in the graph. Every node of the mandatory pattern must be shared with the optional pattern or
  named by the projection that follows (the `WITH`, or the `RETURN`, as a bare variable, a grouping
  key or a `COUNT`/`COLLECT` argument), unless that `RETURN` is `DISTINCT` without aggregates: DAWGS
  carries only the nodes the rest of the query refers to into its left join, so rows that differ
  only in another node are repeats to it, and its join multiplies them
  (`optionalJoinKeysEveryMandatoryNode`). With an `OPTIONAL MATCH` present, `RETURN` may list bare
  variables and `COUNT` aggregates grouped by node variables or by properties of mandatory nodes,
  and there is no `ORDER BY`.
- **`WITH`.** Bare variables (the grouping keys), `DISTINCT`, and aliased `COUNT(x)`,
  `COUNT(DISTINCT x)`, `COUNT(*)`, `COLLECT(node)` and literal text or number constants. A `null` or
  boolean constant declines, and so does a `WITH` that carries only constants after a `MATCH`: DAWGS
  computes such a `WITH` once rather than once per matched row, so `MATCH (n) WITH 60 AS d RETURN d`
  returns one row in PostgreSQL. A query may still open with one, as several pre-built queries do
  (`WITH 60 as inactive_days MATCH …`). A `COLLECT` alias may only be used as `x IN alias` /
  `NOT x IN alias` in a condition, with neither operand in parentheses (DAWGS turns `x IN (alias)`
  and `(x) IN alias` into plain comparisons, which PostgreSQL rejects); that is the "anti-join"
  shape of the pre-built "Domain Admins logons to non-Domain Controllers". `WITH … WHERE`, ordering
  or limits on `WITH`, and `SUM`/`AVG`/`MIN`/`MAX` decline.
- **Pattern predicates.** `WHERE (a)-[:K]->(b)` and its negation: one fixed step, without a
  relationship variable or properties, whose endpoints are bound variables or anonymous nodes that
  may carry labels (`NOT (u)-[:MemberOf]->(:Group)`), at least one of them bound. Only in a query
  stage made of a single `MATCH` clause: in a stage with several `MATCH` clauses or an
  `OPTIONAL MATCH`, DAWGS places every pattern predicate inside the named subquery
  (`s2 as (select …)`) that the stage's last clause is still defining, and refers to that subquery
  by name from inside it, which PostgreSQL rejects (`42P01`). Undirected with a labelled anonymous
  end, `(a)-[:K]-(:L)`, the far node must be another node under DAWGS v0.x, as in its SQL: a
  self-loop on `a` does not satisfy it. v1.0 asks only that the edge join `a` and the labelled end
  in either direction, so a self-loop on an `a` that carries the label does (`hasKindedNeighbor`).
- **`RETURN`.** Variables, property lookups, supported function calls, text and boolean literals,
  and arithmetic built from properties and float literals, with at least one of each
  ([§11.2](#112-matching-dawgss-semantics)). `COUNT` aggregates may appear directly in `RETURN`; the
  other items must then be bare node or relationship variables (grouped by identity and returned as
  entities) or bare property lookups. `DISTINCT`, `ORDER BY` a numeric key, and literal
  `SKIP`/`LIMIT` are supported.
- **Functions.** `id`, `labels`, `type`, `toLower`, `toUpper`, `coalesce` (property and literal
  arguments), `size` (of a property), `split`, and `datetime().epochseconds` / `.epochmillis`
  (inside conditions; returned as a column they decline). A compared function result must have the
  SQL type PostgreSQL gives the other side, the arguments of `toLower`, `toUpper` and `split` must
  be text, and `labels()` and `split()` are never compared with `=`
  ([§11.2](#112-matching-dawgss-semantics)). Everything else declines.

### 11.4 Components and anchors

A `MATCH` pattern is split into **connected components** (groups of steps that share variables).
Each component is matched starting from an **anchor**: one of its node variables, whose candidates
are listed first and extended from there. Choosing a good anchor can make a thousand-fold
difference.

`rankOf` ([`exec.go`](internal/engine/interpret/exec.go)) ranks each node variable, best first:

1. pinned by `id(n) = …`;
2. pinned by `n.objectid = '…'` (one lookup in the objectid index);
3. narrowed by kinds or by a property-index candidate set, whichever is smaller (the two share a
   rank on purpose, so an unselective text match can never outrank a kind with five members);
4. everything else (every node).

Within a rank the smaller estimated set wins. `chooseAnchorHinted` also prices each variable using
the **edge-kind index** ([§6.3](#63-read-indexes-that-postgresql-does-not-have)): if a step needs a
rare edge kind, "nodes that have such an edge" can be the smallest start of all. Once an anchor is
chosen, its candidates come from the first applicable source:

| # | Candidate source |
|---|---|
| 1 | The `id()` value |
| 2 | The objectid index (which returns a set, defensively) |
| 3 | The edge-kind endpoint index, when strictly smaller than the alternatives (never for `*0..`, undirected or kind-less steps) |
| 4 | A property-index candidate set no larger than the smallest kind bitset ([§11.5](#115-turning-conditions-into-index-lookups)) |
| 5 | The smallest kind bitset among the variable's kinds |
| 6 | Every live node |

Every candidate is re-checked against the variable's full constraint and its pushed-down conditions,
and the complete `WHERE` clause is evaluated again on every result. Candidate sources are therefore
pure optimizations: they may propose too many nodes, never too few.

PostgreSQL stops at the first condition of a scan that does not hold, and so it fails a query on a
row only if it reaches the condition that fails there. Which conditions it reaches depends on their
order, and it sorts them by estimated cost (`order_qual_clauses`), whatever order the query wrote.
The cost order differs from the written one under both DAWGS dialects. DAWGS v0.x casts:
`n.x IN [1, 2, 3] AND n.y < 5` is
`(p ->> 'x')::int8 = any(array[1, 2, 3]) and (p ->> 'y')::int8 < 5`, and PostgreSQL runs the `< 5`
cast first, because an `= any(...)` over three or more elements costs more, so a row the `IN`
rejects still fails the query on a `y` of `"abc"`. DAWGS v1.0's conditions differ in cost far more:
`cypher_compare`, `cypher_size` and its other PL/pgSQL helpers cost 100 each, a cast next to
nothing, and among several helpers the cheapest runs first. And its comparisons are unknown where
v0.x's casts failed: in `u.pwdlastset < X AND NOT u.pwdlastset IN [-1.0, 0.0]` PostgreSQL casts the
property for the `IN` first, so a list value fails the query, while the comparison is only unknown
for it. So under both dialects a candidate is rejected by its first pushed-down condition that does
not hold, but its other pushed-down conditions are still evaluated, and an error in any of them
declines the query (`predicatesAdmit`). That raises every error PostgreSQL can raise on the
candidates BloodTrail examines, and more, which only adds declines; it needs no model of either cost
order. (Earlier releases dropped a candidate at the first condition that did not hold, in written
order, and so served `[1]` for the query above over `{x: 1, y: 1}` and `{x: 99, y: "abc"}`, where
PostgreSQL fails.) A row that no candidate source proposes (a node of another kind, or one an index
rules out) is never examined; whether PostgreSQL evaluates a failing condition on such a row depends
on its plan, the plan-dependent errors of [Section 19](#19-limitations).

### 11.5 Turning conditions into index lookups

A `WHERE` condition that mentions only one node variable is *pushed down* to that variable, and the
planner tries to turn it into a candidate set:

- **Kind tests.** `WHERE n:Tag_Tier_Zero` becomes part of the node's kinds, and so a bitset, also on
  variable-length endpoints.
- **Text conditions.** `n.p = 'x'`, `STARTS WITH`, `ENDS WITH` and, when worthwhile, `CONTAINS` use
  the string index. `CONTAINS` is used only when fewer nodes carry the property than the best kind
  bitset holds; a code comment records a regression from 17.7 ms to 1,504.8 ms when that check was
  missing. `n.p IN ['a', 'b']` unions equality lookups. Every text condition other than plain
  equality first requires `StringValuesOnly`
  ([§6.3](#63-read-indexes-that-postgresql-does-not-have)), because PostgreSQL matches those
  operators against the text of *any* value, which the string index does not hold. On a property in
  parentheses, `(n.p) STARTS WITH 'a_b'`, DAWGS passes the literal into `LIKE` unescaped, as for
  `COALESCE` below, so the lookup uses the same stretch of plain text every match must carry (or no
  lookup at all), never the literal itself: `aXb2` matches that pattern too. Under DAWGS v1.0 the
  literal is escaped for every left side, so the lookup uses the literal itself
  (`likeNeedle`).
- **`COALESCE`.** BloodHound often writes `COALESCE(n.system_tags, '') CONTAINS 'admin_tier_0'` (26
  of the 189 pre-built entries in BloodHound v9.10.1 use `COALESCE`, 19 of them in this
  `COALESCE(x, '') CONTAINS` form), meaning "treat a missing property as empty text". Such a
  condition uses the text index only when the default value provably cannot satisfy it, and only if
  the property holds text values only. DAWGS passes the literal into `LIKE` unescaped here
  ([§2.6](#26-cypher-and-how-dawgs-translates-it)), so each `_` in `'admin_tier_0'` matches any
  character. BloodTrail therefore tests the default the way `LIKE` would, and looks up only a
  stretch of plain text that every match must contain: the longest one for `CONTAINS` (`admin`), the
  leading one for `STARTS WITH`, the trailing one for `ENDS WITH`. That gives a superset, and the
  per-row `LIKE` test then decides exactly. A pattern with no such stretch gets no index lookup.
  Under DAWGS v1.0 the literal is escaped here too, so the default is tested against, and the index
  searched for, the literal itself.
- **Values.** `n.p = <literal>`, `'x' IN n.list` (text literal, and only if the property holds lists
  of text), and OR-combinations of those use the value index, but only if the result is at least
  four times smaller than the alternative. A text equality the text lookup above has just answered
  skips this step, which could only find the same nodes. A code comment records that an unselective
  `t.enabled = true` (900k of 920k nodes) would otherwise have turned a 0.85× query into a 2.8× one.
- **Regular expressions.** `n.p =~ '...'` is evaluated **once per distinct value** of the property,
  when there are few distinct values (for example, "Computers with unsupported operating systems"
  has a few dozen distinct operating-system strings), and the union of the matching values' nodes
  becomes the candidate set. It is refused if the property holds non-text values or the pattern is
  not PostgreSQL-compatible ([§11.2](#112-matching-dawgss-semantics)).

The text and value anchors resolve property names against the view **by name**, so a property that
so far exists only in segments is found ([§6.6](#66-two-lessons-written-into-the-view)). The regex
anchor needs the property to exist in the base; otherwise it simply does not anchor, and the query
scans instead.

### 11.6 Walking in the cheaper direction

A standalone variable-length step, such as `(t:Group)<-[:MemberOf*1..]-(a)`, can be walked from
either end; both produce the same set of trails, because whether a trail is valid depends only on
the trail itself. `varLengthReverseEligible` ([`expand.go`](internal/engine/interpret/expand.go))
walks backwards from the far end when:

- the near end is not narrowed by a real condition (an id, an objectid, or a selective predicate;
  kind-only tests such as `(a:User OR a:Computer)` and negated predicates do *not* count as
  narrowing, via `kindOnlyPredicate` and `negatedPredicate`);
- the near end has at least 16 estimated candidates;
- the near end is at least **4 times** larger than the far end.

This rule was sharpened by a real case. BloodHound's "All Domain Admins" pre-built ran 84 times
slower than PostgreSQL (2,650 ms against 32 ms) because two independent things forced a forward walk
from every user in the domain:

1. its kind test, written in `WHERE`, was treated as a narrowing condition;
2. its `LIMIT 1000` sent it to the early-termination driver ([§11.8](#118-after-matching)), which
   can only walk forward.

Both were fixed together: `kindOnlyPredicate` for the first, and `componentPrefersReverseSeeding`,
which keeps such components away from that driver, for the second. The query then ran in 16.5 ms,
faster than PostgreSQL; the forward chunked route had cost 20,031 units of work against 19 for the
reverse walk.

Chains walked by the chain executor (named paths, and chains containing a variable-length step) make
a similar choice: a chain of fixed steps is walked right to left when its rightmost endpoint ranks
strictly better (`chainWalkReversed`).

### 11.7 Executing the pattern

**Fixed steps.** From each bound node, the executor walks its edge list, keeping edges of the right
kind whose far node fits its constraint and pushed-down conditions. A step whose two endpoints are
both already bound becomes a check that an edge exists between them. Two components linked by a
`WHERE` equality such as `a.p = b.q` are joined with a hash join; otherwise they are combined as a
cartesian product, whose size is charged against the budget *before* it is built (computed in
floating point, so a huge product cannot overflow into an affordable-looking number).

**Variable-length steps** reproduce DAWGS's recursive query:

- **trails**: an edge may not repeat within one path, but a node may;
- the depth counts edges, the maximum is the written upper bound (when there is none, 15 under
  DAWGS v0.x and none under v1.0; a written zero declines,
  [§11.3](#113-what-the-planner-accepts)), and the minimum is applied when paths are emitted;
- every distinct trail is a separate result, and a zero-length row of a `*0..` step, bound to a
  path variable, is the one-node path of its start node, as DAWGS builds it;
- conditions on the far endpoint are applied to emitted paths, not used to prune the walk, except
  for one safe shortcut: a neighbour that can neither continue (checked with a binary search in the
  edge-kind index) nor be a valid end is not explored, because it could only produce nothing.

**Long trails.** With no cap under DAWGS v1.0, a walk over a dense, cyclic part of the graph can go
thousands of edges deep, so what one frame of the walk costs must not grow with its depth. The walk
keeps the trail it is on once, shared by every frame of its depth-first stack (`trailWalk`; a frame
is a node, the edge that reached it and its depth), where each frame used to carry its own copy of
the trail. A row a later fixed step clones from a deep one shares its trail edges instead of copying
them. From the 16th step on, the walk also pays for the length: checking a candidate edge against a
trail of *d* steps costs *d*/16 more work units (the check scans the trail), a row emitted at that
depth costs as many more work units and holds as many more live rows (it copies the trail), and each
frame that deep holds one live row while it is on the stack. Those live rows count together with
the rows of the set being built against the one live-row budget. A row whose trails are shorter than
that together costs nothing extra. Over a 2,000-node clique, `*1..` from one node is refused at the
live-row budget ([§11.9](#119-budgets)) after about 73 million work units, with the heap about 200
MiB above where it started; with per-frame copies and no such charge, the same walk had passed 1 GiB
a third of a second in, after half a million work units, and was still growing.

**No edge twice within one pattern, or one clause.** Which steps may not share an edge depends on
the DAWGS version. DAWGS v0.x adds these constraints only between the steps of one pattern, meaning
one comma-separated part of one `MATCH` clause; steps in different comma-separated patterns, or in
different `MATCH` clauses, may use the same edge. So under v0.x
`MATCH (x:User)-[:MemberOf]->(g), (y:User)-[:MemberOf]->(g)` also pairs each user with itself
through its one membership edge, while `MATCH (x:User)-[:MemberOf]->(g)<-[:MemberOf]-(y:User)` does
not. Within one pattern, v0.x forbids two fixed steps from using the same edge, and a fixed step
from using an edge a variable-length step used, but it never constrains two variable-length steps
against each other. A range of exactly one or two steps that is directed and has no variable
(`*1..1`, `*2..2`) counts as fixed steps there, because v0.x's optimizer writes it as such outside
an `OPTIONAL MATCH` (`Step.UnrolledRange`; the gate checks that the translation did,
[§11.10](#1110-the-translate-gate)). BloodTrail reproduces this with **two** sets of used edges, in
which every entry is tagged with the scope it was used in (`Step.EdgeScope`, under v0.x the pattern); a check counts
only entries of its own scope:

| | edge used by a fixed step | edge used by a variable-length step |
|---|---|---|
| a later **fixed** step may reuse it? | no | no |
| a later **variable-length** step may reuse it? | no | **yes** under v0.x, no under v1.0 |

Fixed steps check both sets; under v0.x, variable-length walks check only the first. One merged set
would wrongly stop two variable-length steps from sharing an edge; no second set would wrongly let a
fixed step reuse a trail's edge.

DAWGS v1.0 widens the rule to every relationship of one `MATCH` clause: its comma-separated
patterns, whether or not they share a variable, and two variable-length steps too (v1.0 drops a
pair of trails that overlap). Separate `MATCH` clauses, an `OPTIONAL MATCH`, the clauses after a
`WITH` and a pattern predicate still do not constrain each other. Under the `v1` dialect every step
of a clause carries the clause's scope (`drawEdgeScope`), a variable-length walk checks both
sets, and joining two components of one clause drops each pair of rows that used the same edge
(`sharesScopedEdge`); a join between components of different clauses, which cannot share an edge,
skips the check. The checks are paid for: a walk's candidate charge also counts the earlier trails
it scans, every pair the join examines costs a work unit whether it is kept or dropped (a hash join
finds its pairs bucket by bucket, so a dropped pair would otherwise be free), and comparing two
rows' edges costs one more unit per 16 comparisons. Two more costs grow with the edges a row
carries, and are charged from the 16th on: a fixed step checks each candidate edge against all of
them, at the same rate as a walk's check (`chargeFixedStepTrailScan`), and a join that copies a deep
trail into a merged row (one row of a node-only component paired with each trail row, say) holds the
copy as live rows, as a trail row the walk emits does (`holdMergedTrail`). So under v1.0 the first
query above no longer pairs a user with itself through one membership edge, and over edges a→b, b→c
and c→b, `MATCH (a:User)-[:E*1..2]->(y)-[:E*1..2]->(z)` from `a` has 3 answers where v0.x has 4.

**Self-loops.** PostgreSQL's recursive query applies a cycle rule to whichever edge of the pattern
DAWGS's planner chose to start the recursion from, and that choice depends on internal heuristics
that change between DAWGS versions. Instead of imitating them, BloodTrail declines any
variable-length step whose allowed edge kinds include a self-loop (an edge from a node to itself)
anywhere in the view (`View.SelfLoopHazard`). Without an admissible self-loop the rule can never
fire, so serving is exactly equivalent. Active Directory data normally has no self-loops. Deleting a
self-loop does not clear the hazard until the next compaction.

**Shortest paths inside Cypher** resolve both endpoints (a list of ids for narrowed endpoints, a
kind bitset for kind-only endpoints, "every node" for an unconstrained one, which can only be the
pattern's first-written endpoint, [§11.3](#113-what-the-planner-accepts)) and call the search engine
of [Section 9](#9-the-shortest-path-engine). `shortestPath` uses the one-per-pair mode, the only
mode strategy D serves when neither end fits strategies A and B
([§9.3](#93-the-search-strategies)); the interpreter always sets the work limit strategy D needs.
For `allShortestPaths`, the interpreter must pick one of PostgreSQL's two answers
([§2.6](#26-cypher-and-how-dawgs-translates-it)), and it does not predict DAWGS's choice: it reads
it. The translate gate ([§11.10](#1110-the-translate-gate)) has just produced the SQL PostgreSQL
would run, and `TryCypher` finds the calls to DAWGS's all-shortest-paths functions in it
(`harnessSemantics`), under the dialect's rules, since the same function name can mean different
answers in v0.x and v1.0. Under DAWGS v0.x, a call to the bidirectional function with a non-empty
pair filter means per-pair answers; a call to the unidirectional function, or to the bidirectional
one without a pair filter, means the overall-shortest answer. Under DAWGS v1.0,
`unidirectional_asp_harness`, `unidirectional_asp_harness_v2` and `all_shortest_paths_dag_v2` all
mean per-pair answers, as PostgreSQL showed for every shape probed, in autocommit and in a
`REPEATABLE READ` transaction; the table above `harnessSemantics` records the evidence. The
bidirectional function, which both v1.0 releases still call for some shapes, counts only when its
depth bound is 1, where every answer is one hop and the paths it loses
([§2.6](#26-cypher-and-how-dawgs-translates-it)) cannot occur; any other call to it,
or to an all-shortest-paths function the table does not list, declines. If the SQL contains no such
call, or calls of both kinds, the query declines (`shortest_semantics`). The choice reaches the
interpreter as `Env.AllShortestPerPair`. So on DAWGS v1.0.0, which BloodHound v9.10.0 pins, an
`allShortestPaths` over a range bounded above 1 with both endpoints bound goes to PostgreSQL: to
the bidirectional function, which loses those paths, or, with an id on each end, to
`all_shortest_paths_dag`, which the table does not list. It is not accelerated, and BloodHound gets
the answer stock BloodHound gives. v1.0.2 sends that shape to `all_shortest_paths_dag_v2`, which
the engine serves, when both endpoints carry an equality or `IN` condition on a property or an id;
with any other conditions on both ends (`STARTS WITH`, `s <> t`, endpoints bound by an earlier
`MATCH`) it still calls the bidirectional function, unchanged from v1.0.0, and the engine declines
it there too.

In the overall-shortest mode, which pairs exist decides the answer, so the endpoint sets must be
exactly the ones PostgreSQL's search starts from, already filtered by the `WHERE` clause. An
endpoint handed to the search as a kind bitset (or as "every node") leaves some of its conditions,
such as a kind disjunction or a negation, to the `WHERE` pass afterwards, and a start node that pass
would drop could set the shortest length and hide every other path. In that mode, such an endpoint
is first resolved to its exact list of matching nodes. One kind of condition PostgreSQL's search is
never given: DAWGS applies a pattern predicate (`WHERE (s)-[:R]->()`) to the paths the search
returned, so there a node the predicate rejects does set the shortest length. A query with one in
the pattern's `WHERE` declines in this mode (`shortest_semantics`); in the per-pair mode the order
makes no difference, and it is served.

Without an explicit `s <> t` (or `id(s) <> id(t)`), overlapping endpoint sets are declined, and
PostgreSQL answers, or raises its own error. The overlap test binary-searches the endpoint id lists,
so they are always kept in ascending order; an earlier version passed an `IN`-list's matches in the
order they were written, missed an overlap, and served a query PostgreSQL rejects. Because
PostgreSQL may evaluate its check before the start's conditions have narrowed the starts
([§2.6](#26-cypher-and-how-dawgs-translates-it)), the engine also declines when a node that matches
only the *kinds* of one side lies in the other side's set and has an edge the search would walk from
it (`kindLevelSelfEndpoint`). That is still narrower than PostgreSQL's behaviour under DAWGS v0.x
(v0.8.0 through v0.9.3), whose check reads only the edge the search's first step takes. DAWGS
searches from one side of the pattern and lists the other side's nodes in a filter table, and the
check raises the error when that edge's node at the side searched from is in the filter, whether or
not the node is on the side searched from at all. So when DAWGS searches from the start side, the
hazard is an end node with an outgoing edge of the pattern's kinds; when it searches from the end
side, as it does for the pre-built "Shortest paths to Domain Admins from Kerberoastable users", it
is a start node with an incoming one. A plan that reads the pattern's edges before joining them to
the side searched from evaluates the check on every edge of the pattern's kinds, and raises the
error naming a node that is on one side only; a plan that reads the edges through that side's nodes
never does. Which plan PostgreSQL picks depends on the tables and their statistics, so the error
comes and goes with the plan. On a graph of five users and three computers whose computers hold
sessions, `shortestPath((a:User)-[*1..]->(c:Computer))` answered before `ANALYZE` and failed after
it, naming a computer; it failed every time with nested loops disabled, and never with only nested
loops allowed; with a start narrowed to one user it answered, before and after `ANALYZE`. With 2,000
users and 3 computers it failed after `ANALYZE`; with 3 users and 2,000 computers, or 2,000 of each,
it answered. The Kerberoastable pre-built, verbatim on the same small graph, failed with nested
loops disabled, naming a user that holds an incoming session, and answered with that kind taken out
of the pattern, although the Domain Admins group there has an outgoing edge of the pattern's kinds.
Under v0.x BloodTrail answers such a query with what v0.x's own search gives on a plan that does not
trip that check: v0.x's answers, so `allShortestPaths` keeps the overall-shortest mode and nothing
goes past 15 steps. A test pins that answer with hand-computed rows on every release
(`TestShortestPathWithoutInequalityServesWhereTheV0GuardFails`). DAWGS v1.0 restricts the check to
an edge whose node at the side searched from is one the search starts from, so it raises the error
only for a node on both sides, which the engine's rule above covers: it declines whenever the two
sets share a node. v1.0 therefore answers those queries, and for a `shortestPath` whose paths are
within 15 steps its answer is the same: v1.0 is the independent reference for that case, and the
test compares BloodTrail with it wherever PostgreSQL answers. A sound rule for v0.x would decline
the Kerberoastable pre-built on any real Active Directory graph, where Kerberoastable users have
incoming edges of its kinds (a session on a computer, for one), so it is not applied: under DAWGS
v0.x BloodTrail answers such a query where PostgreSQL gives the same answer or fails
([Section 19](#19-limitations)).

With an explicit `s <> t`, overlapping sets still decline in two modes whose answer the shared nodes
decide. In the overall-shortest `allShortestPaths` mode, PostgreSQL's search keeps no record of
visited nodes, so a path from a shared node back to itself can set the shortest length, and `s <> t`
removes that path only afterwards, often leaving nothing; the engine never walks a pair back to
itself, so it would answer from the next pair's length. And a `shortestPath` whose endpoints both
carry a property or id condition, under a bare `LIMIT`: DAWGS then lists the pairs as the plain
product of the two sets, a shared node's own pair included, and passes the `LIMIT` into the search,
which counts that pair toward it before `s <> t` removes it, so PostgreSQL returns fewer rows than
the limit. All of these decline with reason `self_endpoint` (`ErrSelfEndpoint` in
[`expand.go`](internal/engine/interpret/expand.go)).

The overall-shortest rule is deliberately broader than the divergence it covers: the two answers
differ only when a shared node's shortest cycle over the pattern's own edge kinds is *strictly
shorter* than the shortest pair of two different nodes, and any shared node at all declines
instead. Establishing the narrower condition would cost one cycle search per shared node — with one
endpoint unconstrained, one per node of the other side, more work than the query itself — so the
broad rule stands. Declining is always safe.

The search's row and memory limits are derived from the remaining work budget, capped by the
live-row budget ([§11.9](#119-budgets)); finding more paths than affordable declines the query
rather than truncating it. The remaining work budget is also the search's work limit, and the work
the search reports is charged to the query ([§9.4](#94-limits-and-engineering-details)), so a
search that walks more of the graph than the query can afford declines (`budget`). When the search
itself enforces every remaining condition, the query's own `LIMIT` is also passed into it (below).

The live-row cap is what keeps those two limits honest. The set of paths the search returns is
converted row by row, and that conversion refuses any set larger than `maxCypherLiveRows`, so a
component with more paths than that declines whatever the search was allowed to collect — but it
declines only after the search has already built the whole set. Derived from the remaining work
alone, the limits allowed about 268 million paths and roughly 60 GiB before anything refused; a
path together with the row it is converted into was measured to cost about 465 bytes of resident
memory — about 85 of them the path itself ([§9.4](#94-limits-and-engineering-details)), the rest
the row — so a query could have reached tens of gigabytes resident in a process that already
holds the whole graph in memory. Capping both
limits at the live-row budget moves the same refusal in front of that work: about 2 million paths
and 458 MiB at DAWGS v0.x's default maximum depth of 15, a reduction of about 134 times. Nothing
that served before stops serving, because the cap is exactly the largest set the conversion would
have accepted. The byte cap still scales with the query's own resolved depth, so a query carrying
an explicit deep range keeps its proportional room — a flat ceiling tight enough to matter at depth
15 would have refused one that works today. The depth is reckoned at no more than 127 steps
(`MaxRepresentableDepth`), the longest path the search returns. That is also what an unbounded
pattern under DAWGS v1.0 is reckoned at, which gives it the room of an explicit `*1..127`, up to all
the bytes the live-row budget leaves the query (`liveBytesLeft`): 1.9 GiB, a ceiling only paths far
longer than usual can approach. The paths found stay counted while they are converted into rows.
Strategy B's search buffers ([§9.4](#94-limits-and-engineering-details)) do not get that room under
DAWGS v1.0, because they cost the same whatever the paths' length: their reservation is also capped
(`Query.ScratchLimit`, `shortestPathScratchLimit`) at the byte limit for paths of 15 steps, the room
an unbounded pattern has under DAWGS v0.x, or of the pattern's own bound when that is shallower.
Neither the clamp nor an explicit deep bound buys the buffers more; at the production budgets either
used to admit up to about 1.3 GB of them. Under v0.x the cap is the byte limit itself, so nothing
changed there. Before, the same budgets on the same sparse graph declined 25 MB of buffers under
v0.x and allocated them under v1.0, where the clamp's room meant the reservation refused nothing.

None of the pre-built queries in BloodHound v9.10.1 uses `allShortestPaths` (the shortest-path
entries all use `shortestPath`), and the pathfinding page always asks about one pair, so the two
`allShortestPaths` answers matter for the queries users write. The difference was found by an
end-to-end run on OpenGraph data: for `allShortestPaths` from every user to one repository, an
earlier version returned 9 nodes and 8 edges where PostgreSQL returned 3 and 2.

### 11.8 After matching

For a single-stage query the order is: match, filter with `WHERE`, then join the `OPTIONAL MATCH`.
For a two-stage query, the `WITH` stage (grouping, counting, collecting, or passing rows through)
runs next, and the second `MATCH` is evaluated **once per row carried over**, as PostgreSQL does
when it joins the first stage's result against the next pattern; its `WHERE` is applied to each
carried row's matches before they accumulate (`crossJoinCarried`), so only the surviving rows are
held. Then come `RETURN` grouping, projection, `DISTINCT`, `ORDER BY`, and `SKIP`/`LIMIT`.

- **`OPTIONAL MATCH`** runs after the mandatory `WHERE`. The optional pattern is searched once,
  starting only from the nodes the mandatory part bound (a code comment records 89 ms for the
  unseeded version against about 0.07 ms for the equivalent plain `MATCH`), and joined back; rows
  with no optional match keep their optional variables empty. Two rarer situations decline at run
  time: the same combination of mandatory nodes appearing on several rows while also having optional
  matches (DAWGS's SQL would multiply those rows), and an empty optional variable used later in a
  pattern condition. The first test compares every mandatory node, which matches DAWGS only because
  the planner has already made sure every mandatory node is part of DAWGS's join
  ([§11.3](#113-what-the-planner-accepts)).
- **Grouping.** Groups are keyed by node and edge identity, with −0 normalized to 0 and object keys
  sorted, and an absent property and a JSON-null property form **different** groups, as they do in
  PostgreSQL. `COUNT(x)` skips rows where `x` is empty (so an `OPTIONAL MATCH` that found nothing
  does not count); `COUNT(*)` counts rows. A `COUNT` with no grouping key over zero rows returns one
  row with 0, SQL's rule for aggregates without `GROUP BY`.
- **`COLLECT` anti-join.** `COLLECT(s) AS exclude` builds a set of node ids, and `NOT c IN exclude`
  is answered by a set lookup.
- **`ORDER BY` a numeric property** follows PostgreSQL's measured placement of missing values:
  ascending order is stored null, then numbers, then absent; descending is the exact reverse. Ties
  keep their input order. PostgreSQL guarantees no tie order either, so `ORDER BY` plus `LIMIT` over
  duplicate keys may legitimately choose different rows.
- **Early termination for `LIMIT`.** When a query has a `LIMIT` and no `ORDER BY`, `DISTINCT` or
  `RETURN` aggregate, and its pattern is a single connected piece with no shortest path and no
  `OPTIONAL MATCH` (and it does not prefer a reverse walk), the anchor's candidates are processed in
  batches of 1,024, and processing stops as soon as enough rows have passed the `WHERE` clause.
  Counting filtered rows, not candidates, avoids returning too few when `WHERE` is selective.
  `bench/cypherbench`'s `flag_scan` shape was about 25 times slower than PostgreSQL before this
  existed. The node a batch's candidates are listed for and the node the walk of each candidate
  starts from are one decision (`componentAnchorSym`), as they must be: when a named path over a
  branching chain once took them from two different rules, the walk started from a node nothing had
  bound, and `RETURN p LIMIT 10` returned no rows at all. A step whose start is unbound is now an
  executor error, so the query declines (`errUnboundSymbol`). The reverse variable-length walk and
  the shortest-path search take the `LIMIT` directly, but only when every condition in the `WHERE`
  clause is one the walk or search has itself enforced on every row it produces (`noResidualWhere`;
  each route reports which conditions it enforces). A condition being attached to an endpoint is not
  enough. The reverse walk checks every condition on its near end, not just its kinds, before it
  emits a row; an endpoint inequality such as `a <> t` is never checked by a walk, so it keeps the
  `LIMIT` out. The shortest-path search enforces an endpoint's conditions only when that endpoint
  was resolved to an exact list of nodes; one handed over as a kind bitset enforces only the kind
  tests folded into it, so a kind disjunction or a negation there keeps the `LIMIT` out (the search
  does enforce `s <> t` itself). Before this was made precise, both routes stopped after `LIMIT`
  rows of which the `WHERE` clause then dropped some, and returned fewer rows than PostgreSQL:
  `(t:Group)<-[:MemberOf*1..]-(a) WHERE (a:User OR a:Computer) … LIMIT 5` counted a nested group
  toward the five and returned four. The reverse walk also needs its pattern to be the only
  connected piece of its query part, as the batch driver does: under DAWGS v1.0 the
  comma-separated patterns of one `MATCH` never share a relationship, so the join with another
  piece drops rows the walk produced. A walk that stopped at `LIMIT` rows, all of them through the
  other pattern's one edge, returned none where PostgreSQL returned the limit.
- **Fast paths.** `MATCH (u:User) RETURN count(u)` is answered from the kind bitset's member count.
  `RETURN DISTINCT` over a simple scan streams distinct values chunk by chunk, applying `WHERE` and
  charging the row budget per distinct value, so `RETURN DISTINCT u.enabled` over hundreds of
  thousands of users is served.

### 11.9 Budgets

| Budget | Value | What it bounds |
|---|---|---|
| Result rows (`maxCypherRows`) | 100,000 | Rows in the final answer |
| Work (`maxCypherWork`) | 2²⁸ (about 268 million) units | One unit per candidate node looked at, per edge inspected, per row produced, inside the shortest-path search too ([§9.4](#94-limits-and-engineering-details)), and more for wide rows and long conditions (below); checked every 1,024 units, a check that also stops a request whose context was cancelled |
| Live rows (`maxCypherLiveRows`) | 2,000,000 rows of up to 1 KiB | Everything the query holds at once: at most that many rows, and at most that many KiB (1.9 GiB) of rows and what is kept with them. This is what bounds memory. It was added after one benchmark query under an aggregate grew to 6.7 GiB and was killed for lack of memory |

**What a live row costs.** A query's text decides how wide its rows are: every pattern step,
`RETURN` column, aggregate and `WITH` item adds something to each. So the live-row budget counts
bytes as well as rows (`rowBytes`, in [`row_size.go`](internal/engine/interpret/row_size.go)). A row
of a one- or two-step pattern takes 170 bytes to 1 KiB, its named path and a 15-step trail included,
and costs one live row and no more. A query with wider rows reaches the 1.9 GiB with fewer of them:
100 aggregates over a million groups decline. Counted with the rows are the values projected from
them, grouping, `DISTINCT` and join keys, and the id sets `collect()` builds. An operator's input is
counted together with its output (`hold`) and given back row by row as it is used up, so a step that
turns each row into one other counts one set of rows, not two. A join counts both of its sides and
its result, an `OPTIONAL MATCH` included: the rows it extends stay counted while its own pattern is
matched. An answer returns a node or relationship once for each column and path it appears in, so
the finished answer is held to the same number of bytes, together with the rows it is built from
(`maxCypherAnswerBytes`).

**What else costs work.** Copying a row past its first KiB costs a unit per 128 bytes. Evaluating a
condition that the scan could not apply (one over two variables, say) or a `RETURN` item costs a
unit per eight parts of the expression, on every row (`evalUnits`), and looking symbols up in a row
that binds many costs a unit per 64 comparisons. An ordinary query pays little or none of this.
Every loop over rows also counts them towards the next 1,024-unit check, whatever they cost
(`pass`): filtering, joining, grouping, projecting, sorting, removing duplicates and building the
answer all stop when the request is cancelled.

A variable-length walk past 15 steps charges its length to the work and live-row budgets as well
([§11.7](#117-executing-the-pattern)); the live rows its long trails hold are added to the size of
the row set being built, under the one live-row budget. So these two also bound the depth DAWGS
v1.0 leaves uncapped. A pattern predicate's edge scan (`WHERE NOT (u)-[:MemberOf]->(:Group)`) is
charged per edge examined too (`chargePatternEdge`), because every candidate evaluates all of its
pushed-down conditions ([§11.4](#114-components-and-anchors)). The search returns paths as nodes and
edge kinds, so a named shortest path has its edges looked up afterwards, charged per edge slot read;
each node the paths leave is read once for all of them (`resolvePathHops`), so 96,000 paths out of
one hub cost one pass over its edges.

Exceeding any budget declines the query; the interpreter never returns a partial answer. Where
possible the check happens before the work: the size of a cartesian product is charged before it is
built, a named "V-shaped" path's fan-out is estimated from the anchor's degree, and a large
kind-only scan with `ORDER BY` whose kind exceeds the row budget declines before scanning. A shape
the executor cannot run (a node carried through `WITH` and matched again, a named list of
relationships) declines before anything is matched, whichever stage it belongs to
(`shapeUnsupported`). A second
`MATCH` after a `WITH` that shares no variable with the first stage is the same kind of product:
it is refused as soon as its first carried row shows the product cannot fit the work budget, and
the rows it holds while it runs are charged to the live-row budget: the carried rows still to come,
one carried row's match, whose rows the merged ones replace one by one (`mergeSeed`), and the rows
kept so far. So are the rows the early-termination driver keeps across its batches, the
extra rows a step between two already bound nodes fans out into, and the rows an anchor scan
collects (`scanAnchorHinted`), together with the rows already matched while the next pattern of the
same stage is matched: `MATCH (a:User), (b:Group) WHERE a.name = b.name` holds both scans before it
joins them. (Before these were charged, a cross join after `WITH` held its whole product, 2.25
million rows for 1,500 × 1,500, to keep 1,500, and two scans were held whole whatever their size.)
A scan keeps only the candidates its pushed-down conditions admit, so BloodHound's "Tier Zero AD
principals synchronized with Entra ID" holds the synced Entra principals and the Tier Zero AD
principals, not every node. The same correlation without those conditions,
`MATCH (E:AZBase) MATCH (A:Base) WHERE E.onpremid = A.objectid`, holds every node of both kinds:
components are matched in the order of their variables' names, so the `Base` scan (`A`) runs first
and is held, counted once, while the `AZBase` scan runs, and the query declines once the two
together pass two million rows (about 784,000 on the one-million-node benchmark graph, so it is
served there; about five million on a graph of 4.76 million nodes). A scan that streams instead,
as `RETURN DISTINCT`'s does, keeps nothing per candidate and is not charged for it.

### 11.10 The translate gate

The interpreter is an independent implementation, so it could in principle accept a query that DAWGS
cannot translate, and that PostgreSQL would therefore never run. After planning, `translateGate`
([`gate.go`](internal/engine/gate.go)) runs DAWGS's real Cypher-to-SQL translator on a **copy** of
the query, with the options DAWGS's PostgreSQL driver translates Cypher text with
(`textTranslationOptions`), so that the SQL it inspects is the SQL PostgreSQL would run. Under
`legacy` that follows the driver's optimizer setting (`pg.SetOptimizedTranslation`). Under `v1` the
optimizer is always on, because DAWGS v1.0 translates Cypher text with it on whatever that setting
says; the setting reaches only its builder queries, which never reach the gate. For a query with an
`allShortestPaths` pattern, `TryCypher` then reads which all-shortest-paths functions the SQL calls
([§11.7](#117-executing-the-pattern)), and under `v1` it reads the column names off the SQL
(`translatedColumnNames`, [§11.2](#112-matching-dawgss-semantics)) and, where the plan asks, what an
`ORDER BY` name sorts by (`translatedOrderFollowsAliases`). For every query it checks the SQL for
the mistakes listed below. Then the SQL is discarded. The copy matters because the translator can
modify its input, and the plan still points into the original. Kind names are resolved from the
view's kind table by a mapper that fails outright on an unknown kind, rather than returning an empty
kind list, which DAWGS's "has all of these kinds" test would treat as matching every node. The one
exception is an edge kind the plan itself reported as unknown
([§11.11](#1111-edge-kinds-postgresql-does-not-know)). If translation fails, the query goes to
PostgreSQL, which then reports the same error it always would.

Translating costs tens to hundreds of microseconds a query, more under DAWGS v1.0, and BloodHound
sends the same texts again and again, so what `TryCypher` reads off a translation is kept, per
query text, in a cache of 512 entries (`gateCache`,
[`gate_cache.go`](internal/engine/gate_cache.go); a text over 8 KiB is translated every time).
DAWGS's translator depends on the parsed query, the graph id, the translation options and the kind
mapper's answers, and on nothing else: none of the translators of the releases BloodTrail runs on
keeps state between calls or reads the request's context. So the cache key is the text, the dialect,
the graph id and, under `legacy`, the optimizer setting, read once for both the key and the
translation, and each entry also records every kind name the translator asked for and the id it was
given. A cached entry is reused only while each of those names still resolves to the same id in the
view the query runs on; a kind added, renamed or moved translates the query afresh.

**SQL that does not say what the query says.** Some shapes DAWGS translates into SQL that
PostgreSQL answers with other rows than the query asks for, or refuses. The engine would answer as
the query is written, so these go to PostgreSQL. `translatesAsWritten`
([`gate_answer.go`](internal/engine/gate_answer.go)) recognises the mistake in the SQL rather than
the shape in the query, so a DAWGS release that translates a shape correctly has it served without
a change here:

| In the SQL | Query | Versions |
|---|---|---|
| A condition naming a column of an earlier result is applied where a variable-length step picks its start nodes, and not where the step is joined back to that result. Every earlier row with such a start node comes back, whether or not it meets the condition itself. A column with the same value in every row (a constant, or a `WITH` that returns one row) cannot do this and is served | `(a)-[*1..]->(b)-[*1..]->(c) WHERE a.d = b.d` | v0.x, v1.0 |
| | `MATCH (a)-->(b) MATCH (b)-[*1..]->(c) WHERE a.d = b.d`, or `WHERE a.d = 5` | v0.x |
| A node an earlier result carries is read from the node table again without being compared with itself, so the step may end at any node | `MATCH (a:A) MATCH (x)-->()-[*1..]->(a)`, `(a)-->(b)-[*1..]->(a)` | v0.x |
| A condition of the `WHERE` is inside a pattern predicate's subquery, under its `NOT` or `OR` | `shortestPath((s)-[*1..]->(t:A)) WHERE s.d = t.d AND NOT (s)-[:R]->()` | v0.x, v1.0 |
| A path is assembled from graph 0, which has no relationships, so every path is `NULL`. DAWGS loses the graph's id once it has translated a pattern predicate as a subquery, in the same `MATCH` or an earlier one; one undirected step between two bound nodes is tested without a subquery and is served | `MATCH p = (a)-->(b) WHERE (a)-[:R]->() RETURN p` | v1.0 |
| A whole relationship is cast to a relationship id (42846) | `(a)-[r]->(b)-[*1..2]->(c) WHERE c.d = 5 RETURN r` | v1.0 |
| A join names a table that is joined only after it (42P01) | `MATCH (a) MATCH (b)-->(b)`; under v0.x also `MATCH (b)-->(b) WITH b …` | v0.x, v1.0 |
| A `SELECT` list, its `GROUP BY` and `ORDER BY` expressions counted along, has more than 256 entries. PostgreSQL refuses more than 1,664 in one list (54011), and as many columns in a row its plan passes on; a node or relationship is one entry and up to five such columns, so 256 stays clear of both. The widest list of a query BloodHound ships has six | A `RETURN` or `WITH` of 1,700 columns; a pattern of 300 steps, whose nodes and relationships are carried from step to step | v0.x, v1.0 |

Under `legacy`, the ranges the translation wrote as fixed steps must also be as many as the plan
counted (`Query.UnrolledRanges`), because the plan's edge rule depends on them
([§11.7](#117-executing-the-pattern)); with the driver's optimizer switched off none are, and a
query with such a range declines.

The gate proves that DAWGS can **translate** a query, tells which `allShortestPaths` answer
PostgreSQL would give, and excludes the mistakes above. It does not prove that PostgreSQL would run
the SQL without an error: some translations fail only when executed (`(n.p) = 1` compares text with
a number), which is why the planner refuses those shapes itself
([§11.2](#112-matching-dawgss-semantics)). That BloodTrail's
**answers** equal PostgreSQL's is established separately, by differential testing ([Section
16](#16-correctness-strategy)); the parity rules in [§11.2](#112-matching-dawgss-semantics) record
where the two were found to disagree, whether by those tests, by reading DAWGS's generated SQL, or
in review.

### 11.11 Edge kinds PostgreSQL does not know

A query can name an edge kind that is not in PostgreSQL's kind table at all. BloodHound retires
kinds between releases, so a saved or custom query that names one of those alongside many others is
an ordinary case, and so is a typing mistake. The two DAWGS generations answer it differently:

- **DAWGS v0.x** fails the whole query. BloodTrail declines (`unsupported`), and PostgreSQL reports
  the error.
- **DAWGS v1.0** leaves the unknown kind out of the pattern's list, so `[:MemberOf|NoSuchKind]`
  means `[:MemberOf]`, and `[:NoSuchKind]` alone matches no edge. Under `v1` BloodTrail does the
  same: the plan resolves the kinds the view holds, and gives a pattern with none left a kind id no
  edge carries (`resolveEdgeKinds`), never an empty list, which would mean "any kind".

The view names the kind of every edge it holds, so a kind it does not name has no edge in it. That
does not prove PostgreSQL knows no such kind: one can be registered before any row carries it, and
BloodHound renames kinds, so the view may hold the same kind under its old name until the rename is
noticed. So the plan lists every such name (`Query.UnregisteredEdgeKinds`), and before executing,
`TryCypher` asks PostgreSQL's kind table for them in one query (`kindsUnregistered`). If it holds
one after all, or cannot be read, the query declines with `unknown_kind`. The answer is not cached,
because the kind can be registered at any moment; a query whose edge kinds the view holds asks
nothing.

The translate gate ([§11.10](#1110-the-translate-gate)) must see the same query PostgreSQL would.
For the names the plan listed, and no others, its mapper returns the error the linked DAWGS's own
mapper returns for a missing kind, and DAWGS then decides what the query becomes.

Three cases still go to PostgreSQL under `v1`:

- A `shortestPath` or `allShortestPaths` none of whose kinds exists. DAWGS's
  `all_shortest_paths_dag` reads an empty kind list as every kind, and v1.0.0 passes it one: there
  `allShortestPaths((a)-[:NoSuchKind*1..3]->(b))` between two node ids returns paths over other
  kinds, where v1.0.2 and v1.0.3 return none. With one existing kind in the list the query is
  served.
- An unknown name anywhere else: a node label (`(n:NoSuchKind)`), or a kind test on a relationship
  variable.
- An unknown kind in a query-builder read's node conditions. Its edge kinds follow the rule above
  (`buildKindMask`), with the kind looked up by name in PostgreSQL as every builder kind is
  ([§8.4](#84-completing-the-answer)).

**Code.** [`plan.go`](internal/engine/interpret/plan.go): `Plan`, `Query`, `Part`, `Step`,
`NodeConstraint`, `HasAllShortestPaths`, the extractors (`extractStringAnchor`,
`extractValueAnchor`, `extractRegexAnchor`, `coalescePropOpLiteral`, `likeCoalesceAnchor`), the
parity checks (`equalityShapeServed`, `sqlClassOf`, `classesComparable`, `checkInOperands`,
`checkPropertyLookup`, `checkPatternPredicate`, `relationalComparisonSafe`, `likeNeedleServed`,
`projectionTypingOK`, `isFloat8Arithmetic`, `orderByNameMisresolved`), the shape rules
(`addPatternPart`, `addShortestPathPart`, `finalizeShortestPaths`, `buildStep`, `planOptionalPart`,
`optionalJoinKeysEveryMandatoryNode`, `drawEdgeScope`), `desugarReturnAggregates`.
[`sqlnum.go`](internal/engine/interpret/sqlnum.go): the PostgreSQL types of numbers (`sqlNum`,
`dawgsHint`, `printedFloatSQLNum`, `negatedLiteralSQLNum`, `numericStepServed`,
`integerArithmetic`, `float8Arithmetic`).
[`translation_gaps.go`](internal/engine/interpret/translation_gaps.go): conditions DAWGS misplaces
(`translationGapDiverges` and its rules).
[`cypher_compare.go`](internal/engine/interpret/cypher_compare.go): DAWGS v1.0's ordered
comparisons (`cypherCompare`, `typedOrderingServed`).
[`text_v1.go`](internal/engine/interpret/text_v1.go): DAWGS v1.0's text operators, arithmetic over
`coalesce()`, equality between two properties and `size()` (`stringPredicateV1`,
`coalesceArithmeticV1`, `nullifPropertyV1`, `cypherSizeV1`).
[`exec.go`](internal/engine/interpret/exec.go):
`Execute`, `Budgets`, `workMeter`, `rankOf`, `chooseAnchorHinted`, `scanAnchorVisitReusing`,
`predicatesAdmit`, `chainWalkReversed`, `boundNode`, `adjacency`, `sharesScopedEdge`,
`chargeFixedStepTrailScan`, `holdMergedTrail`.
[`row_size.go`](internal/engine/interpret/row_size.go): `LiveRowBytes`, `rowBytes`, `hold`, `grow`,
`evalUnits`.
[`expand.go`](internal/engine/interpret/expand.go):
`varLengthReverseEligible`, `kindOnlyPredicate`, `expandVarLengthTrailsForSeed`,
`expandVarLengthTrailsToSeed`, `trailWalk`, `deepTrailHops`, `expandShortestPathComponent`,
`ErrSelfEndpoint`, `kindLevelSelfEndpoint`, `pairFilterEndpoint`, `resolveEndpoint`,
`kindBitmapEnforces`, `reverseTrailRowCap`, `shortestPathLimit`, `noResidualWhere`.
[`pipeline.go`](internal/engine/interpret/pipeline.go): `runQuery`, `componentAnchorSym`,
`componentPrefersReverseSeeding`, `limitChunk`, `crossJoinCarried`, `runKindCount`,
`runDistinctStreaming`, `countAggregate`, `leftJoinOptional`.
[`eval.go`](internal/engine/interpret/eval.go) and [`value.go`](internal/engine/interpret/value.go):
expression evaluation and the value model (`Env.AllShortestPerPair`, `Env.Ctx`,
`evalArithmeticTyped`, `parseFloat8Text`, `likeNeedle`, `inCastProperty`, `hasKindedNeighbor`,
`evalListLiteralEquality`, `untypedCoalesce`, `evalCoalesceV1`, `parseLikePattern`).
[`names_v1.go`](internal/engine/interpret/names_v1.go): `v1RawColumnName`, `PGColumnNameV1`,
`orderByNamesV1`.
[`regexfast.go`](internal/engine/interpret/regexfast.go): `RegexMatcher`, `PgRegexCompatible`,
`pgBracketsAndBoundsAgree`, `pgFoldSubject`. [`serve_cypher.go`](internal/engine/serve_cypher.go):
budgets, `safeExecuteCypher`, `cypherExecReason`, `projectionValueKinds`,
`projectionValueKindsAs`, `projectsTextColumn`, `buildCypherRowsResult`, `materializeNodeAs`,
`mapCypherJSONObjectValue`. [`values_v1.go`](internal/engine/values_v1.go): `normalizeNumbersV1`,
`decodeJSONV1`, `materializeScalarV1`, `mapJSONNodeCompositeV1`, `mapJSONPathCompositeV1`.
[`keys_v1.go`](internal/engine/keys_v1.go): `translatedColumnNames`,
`translatedOrderFollowsAliases`. [`gate_cache.go`](internal/engine/gate_cache.go): `gateCache`,
`translateForVerdict`.
[`gate.go`](internal/engine/gate.go): `translateGate`, `textTranslationOptions`, `harnessSemantics`,
`walkStatement`, `snapshotKindMapper`. [`eval.go`](internal/engine/interpret/eval.go):
`resolveEdgeKinds`. [`engine.go`](internal/engine/engine.go): `kindsUnregistered`,
`buildKindMask`. [`gate_answer.go`](internal/engine/gate_answer.go):
`translatesAsWritten` and its rules.

---

## 12. Write-through

A cache is useful only if it is never stale. BloodTrail's rule is: **when a write call returns to
BloodHound, every query issued afterwards, including the caller's very next one, already sees that
write.** This is *write-through*: the write goes through to PostgreSQL, and the replica is updated
on the way back. For a batch, the call that returns is `BatchOperation`, or a `Commit` inside it: a
separate read made while the batch is still open may not see rows it has flushed since.

### 12.1 Record the keys, then read back the truth

The obvious way to update a copy would be to redo each write against it: "this is an upsert, so if
the node exists merge its properties, otherwise create it…". That would mean re-implementing, and
forever keeping in step with, PostgreSQL's own rules for upserts, cascading deletes and partial
failures. BloodTrail avoids that entirely:

1. While a write runs, its observer records only **which keys it touched**: node ids, node
   objectids, edge ids, and edges identified by (start id, end id, kind) or by (start objectid, end
   objectid, kind) -- or, for an upsert whose endpoints are not both plain objectid strings, by
   one identity property and value per endpoint ([§12.3](#123-reading-back)).
2. After PostgreSQL commits, the engine **reads those keys back** from PostgreSQL on a separate
   connection, which sees only committed data.
3. A key whose row exists becomes an **upsert** carrying its complete post-commit state. A key whose
   row is gone becomes a **tombstone**.

"Absent on read-back" means the same thing whether the row was deleted directly, removed by a
cascade, or never created because part of a batch failed, so all of those are handled by the same
code. The replica converges to exactly what PostgreSQL committed for the touched keys, without
knowing *how* PostgreSQL got there. It takes one thing for granted, that the write is over by the
time its keys are read. A write that failed on the client's side may not be, so it is waited for
first ([§12.6](#126-a-failed-write-postgresql-is-still-running)).

Some writes cannot be described as a list of keys, because their affected rows are not known in
advance: `DeleteNodesByKinds(include, exclude)`, `DeleteRelationshipsByKinds(kinds)`, and a builder
`Delete` on relationships filtered only by edge kind. These are recorded as **criteria**, and the
criteria choose which rows of the current view to read back: every live node with any `include` kind
(every live node if `include` is empty) and no `exclude` kind, the same rule as DAWGS's SQL, or
every edge of the named kinds, including the delta's edges whose endpoint has not arrived yet
([§6.7](#67-fold)). Those rows are re-read by id like any other key (`viewCandidates`,
`rereadByID`): a row PostgreSQL deleted comes back absent and is tombstoned (a node with all its
edges), and a row PostgreSQL kept comes back present and is staged as it is now. The view only
chooses *which* rows to ask about; the answer is always PostgreSQL's. That matters because a
kind-scoped delete races other writers: a row of the deleted kind that another writer committed
after the `DELETE`'s snapshot, and whose apply ran first, must survive. An earlier version carried
the delete out against the view as an instruction ("tombstone every edge of kind K") and erased such
rows while staying SERVING. With read-back the result no longer depends on the order in which
concurrent writes are applied, and the one key a read-back cannot resolve -- an objectid-keyed edge
BOTH of whose endpoints are named by neither PostgreSQL nor the view, so that neither one can
anchor a lookup of the edge -- is a reload rather than a missing row
([§12.3](#123-reading-back)). A delete whose criteria name
more rows than PostgreSQL deleted costs only extra re-reads. Enumerating the candidates scans the
view's kind bitsets (or every node for an empty `include`) or the edge-kind column once, inside
`Apply`; it never touches a query's read path, and the re-reads go 50,000 ids per round trip.

The candidates are the one thing read-back stages that the write itself does not bound: one
`DeleteNodesByKinds` names the whole graph if its kinds cover it, and every deleted node also stages
a tombstone for each of its edges. Staging costs about 390 bytes an entry, through the read-back's
results, the segment builder, the segment and the warmed view, against the 28 bytes per edge and 52
per node the replica takes ([§15.1](#151-cost-per-element)): deleting 40,000 nodes and their
million edges grew the heap by 403 MiB in one apply beside a 32 MiB replica, all of it before the
memory limit was consulted. So enumeration counts what the candidates can stage, one entry each plus
a candidate node's edges as the cascade would find them, the delta's included (the lengths of the
view's adjacency slices, already built for a published view, so the count walks no edge), and stops
once that passes the larger of 65,536 and a sixteenth of the view's nodes plus edges
(`candidateStagingBound`). Read-back then re-reads and stages nothing and records a fallback, and
the reload loads what PostgreSQL still holds. Below the bound the transient stays under about 25
bytes per element of the graph, less than the replica's own size. A delete that large is one of
BloodHound's bulk deletions of collected data, rare and started by a user, and it leaves a smaller
graph to load; staged, it would have triggered a compaction, a rebuild of the base, anyway
(`TestKindDeleteOfMostOfTheGraphFallsBackInsteadOfStagingIt`).

The criteria must also name kinds the way PostgreSQL does. The replica learns kind names when its
base is built (or adopted from a snapshot file, [§14.3](#143-boot)) and from the rows that writes
bring back, but PostgreSQL can know more: an OpenGraph
upload registers its source kind before it writes any node, so a failed upload leaves a kind that
PostgreSQL knows and no row carries, and BloodHound's "delete sourceless data" then names it as an
`exclude` kind. So during read-back, any kind the criteria name that the view does not know is
looked up in PostgreSQL's kind table (`resolveCriteriaKinds`), the kinds found are added to the new
segment, and candidates are matched by kind id. (Before this, that delete switched the engine to
FALLBACK and a full reload, although PostgreSQL's own delete was correct.) A kind unknown to
PostgreSQL as well behaves as it does with the plain PostgreSQL driver: as an `include` kind, or in
an edge-kind delete, it matches nothing, and as an `exclude` kind it makes DAWGS's PostgreSQL driver
refuse the delete before sending any SQL, and a refused delete records nothing. If read-back ever
meets an `exclude` kind it still cannot resolve, it does not guess: the engine enters FALLBACK.

Criteria are recorded only after PostgreSQL reports that the delete succeeded; a delete that failed
in a way that may have taken effect records a fallback instead ([§5.5](#55-the-write-side)).

### 12.2 What the observers record

| Call | Recorded |
|---|---|
| Transaction `CreateNode`, `CreateRelationshipByIDs` | The id PostgreSQL returned (after success); a fallback if the call fails |
| Transaction `UpdateNode`, `UpdateRelationship` | The entity's id |
| Builder `Update`/`Delete` on nodes; `Update` on relationships | The ids of an `id(n) IN $ids` (for relationships, `id(r) IN $ids`) filter; any other filter is a fallback |
| Builder `Delete` on relationships | The kinds, if the filter is only relationship-kind matchers (recorded after success, as criteria): the kinds every matcher lists, since DAWGS ANDs them, and nothing at all when no kind is in all of them (that delete removed nothing); anything else is a fallback |
| Builder `Query`/`Fetch` on nodes, `Query` on relationships, with an updating clause in the final criteria | A fallback |
| Batch `CreateNode` | The preset id if there is one, else the text `objectid`, else a fallback (recorded before the create, which DAWGS buffers) |
| Batch `CreateNodes` | Every returned id; a fallback if the call fails |
| Batch `DeleteNode`, `DeleteRelationship`, `UpdateNodes` | The ids |
| Batch `UpdateNodeBy` (ingest's node upsert) | The `objectid`, if the identity properties are exactly `["objectid"]`; otherwise a fallback |
| Batch `CreateRelationship`, `CreateRelationshipByIDs` | The (start, end, kind) triple; a batch insert does not return the new id |
| Batch `UpdateRelationshipBy` (ingest's edge upsert) | The (start objectid, end objectid, kind) triple and both objectids, if both endpoints are identified by exactly `["objectid"]` with a string value; otherwise, if each endpoint is identified by one property with a plain lowercase name and a value JSON can encode, the triple and both endpoints as identity keys ([§12.3](#123-reading-back)); otherwise, or if the edge carries identity properties of its own, a fallback |
| `DeleteNodesByKinds`, `DeleteRelationshipsByKinds` | The criteria (after success) |
| `Run`, `WipeGraph`, `Raw`, `WithGraph`, data-changing Cypher in a write transaction | A fallback |
| `SetDefaultGraph` | Nothing, if the default graph afterwards is the first one or the one before it, and any view was loaded from it; otherwise a fallback ([§5.3](#53-the-wrapper)) |
| Any write made through a *read* transaction ([§5.4](#54-the-read-side)) | A fallback |

Recording a key *before* the write runs is safe even if the write then fails, because read-back
reports what actually exists. Transaction creates and batch `CreateNodes` record *after* success,
because the id is known only then. Batch relationship creates record their (start, end, kind)
triple up front, and batch `CreateNode` its key: DAWGS's batch keeps a node whose flush failed and
can still create it at a later flush. A failed batch `CreateNodes` records a fallback, because DAWGS
runs it as a transaction of its own whose `COMMIT` can fail after PostgreSQL made it durable. So
does a failed transaction create, because DAWGS also returns an error when it cannot decode the row
its `INSERT` returned, and code that carries on commits that row; when the transaction rolls back
instead, as it does whenever the code returns the error, the record is dropped with it.

A builder's filter is recorded as DAWGS runs it: a `Filterf` provider is called once, and every
criterion is copied when it is passed, so neither a provider that would answer differently a second
time nor a criterion changed afterwards can make the record name other rows than the write touched.

A batch that returned an error also has that fact recorded alongside its keys
(`settleBatchOutcome`, `ChangeSet.RecordWriteIncomplete`), which asks for nothing by itself and is
not a fallback. It exists for the one key shape where "PostgreSQL has no such row" is ambiguous
rather than benign -- an objectid-keyed edge whose endpoints match nothing and whose edge therefore
cannot be looked up either ([§12.3](#123-reading-back)) -- since what that means depends entirely
on whether the write that recorded it got as far as creating the row.

### 12.3 Reading back

`readBack` ([`readback.go`](internal/engine/readback.go)) runs these queries after commit, on the
write path's own pool ([§5.2](#52-registration-and-open)): a mid-batch `Commit` applies while its
batch still holds a connection from BloodHound's pool, and a second connection from that pool is
what saturated writers once waited on each other for. `$1` is the driver's current default graph,
and a read-back whose default graph is not the one the view holds is an error, so a fallback: its
rows belong to another replica. Changing the default graph through the driver records a fallback
anyway ([§12.5](#125-fallback)); this check does not depend on that.

```sql
-- nodes by id, in chunks of 50,000
SELECT id, kind_ids, properties FROM node WHERE graph_id = $1 AND id = ANY($2)
-- nodes by objectid, in chunks of 5,000 (several rows per objectid are allowed)
SELECT id, kind_ids, properties FROM node WHERE graph_id = $1
       AND properties->>'objectid' = ANY($2::text[])
-- edges by id
SELECT id, start_id, end_id, kind_id FROM edge WHERE graph_id = $1 AND id = ANY($2)
-- edges by (start, end, kind), 500 triples a statement as three arrays, probed one triple at
-- a time on the graph's own partition (here graph 2's); the condition follows the unique key's
-- column order (below), this is DAWGS v0.8.1's and later
SELECT e.id, e.start_id, e.end_id, e.kind_id
  FROM unnest($1::int8[], $2::int8[], $3::int2[]) AS v(start_id, end_id, kind_id)
  CROSS JOIN LATERAL (
    SELECT p.id, p.start_id, p.end_id, p.kind_id FROM "edge_2" p
     WHERE p.start_id = v.start_id AND p.start_id >= v.start_id AND p.start_id <= v.start_id
       AND p.kind_id = v.kind_id AND p.end_id >= v.end_id AND p.end_id <= v.end_id
    OFFSET 0) e
-- edges by ONE endpoint and kind, for a triple whose other endpoint cannot be named;
-- $4 is 5,001, one past the fan-out cap (mirrored on start_id)
SELECT id, start_id, end_id, kind_id FROM edge WHERE graph_id = $1
       AND end_id = ANY($2) AND kind_id = $3 LIMIT $4
```

Every one of these statements, and the kind lookups below, is sent as PostgreSQL's unnamed
statement, which PostgreSQL plans afresh for its parameters on every execution (`planSafeExecMode`
in [`writepool.go`](internal/engine/writepool.go): pgx's `QueryExecModeCacheDescribe`, or
`QueryExecModeDescribeExec` when the connection disables the description cache it needs; any mode
the deployment configured in place of pgx's default is kept). pgx's default prepares each statement
under a name, and once PostgreSQL has planned a named statement five times it also makes a generic
plan, for no parameter values in particular, and keeps using it whenever it looks no dearer than the
custom plans did. That plan is costed for the table as it was when it was made, and is not costed
again as the table grows, only replaced when something invalidates it, such as an `ANALYZE`. On the
write path's two long-lived connections it is made early in an ingest, while the edge table is small
and a hash join that reads the whole partition is the cheapest plan; kept while the ingest grew the
table, it read all 2.4 million edges for every 500-triple batch, 1.3 s a batch. Measured on the
1M-node graph, removing that plan barely changed the whole ingest: 837 s, against 852 s before the
change (under BloodHound v9.9.0) and stock's 160-166 s, because a fresh plan had a problem of its
own, the subject of the next paragraph. Parsing every execution cost about half a millisecond a
batch for the 1,500-parameter statement the triple query used to be, and costs less for the
three-parameter one above. The write path's pool has that mode as its connections' default, and a
statement that falls back to BloodHound's pool carries it itself, so BloodHound's own statements are
unchanged (`TestReadBackEdgeBatchNeverRunsAGenericPlanCachedOnASmallTable`). The serving path's pool
sends the statements that complete a served answer, the triple query among them, the same way
([§8.4](#84-completing-the-answer)). A server-side `plan_cache_mode` would do the same, but as a
connection parameter it fails every connection made through a pooler that refuses unknown startup
parameters.

**Looking edges up by triple.** The triple query used to ask for three equalities, `(start_id,
end_id, kind_id) IN (VALUES ...)`. A probe's values come from the batch, so when PostgreSQL plans
the join it estimates each equality from the column's average, one over its number of distinct
values, whatever the value turns out to be: no statistics, lagging or fresh, tell it that a batch of
edges into Domain Users probes a node with a hundred thousand edges of that kind. Weighed on
averages of about one row each, the unique key and the `(end_id, kind_id)` index were a near tie
(8.32 against 8.29 a probe mid-ingest), which small differences between the two indexes decide. On
the 1M-node ingest PostgreSQL took the second, so every triple of a batch into Domain Users read all
of the group's existing members, about 2.6 s a batch, which kept the triple query the dominant
statement of the ingest. The statement (`edgeTripleSQL`, [`edgekey.go`](internal/engine/edgekey.go))
now looks each triple up on its own, through the unique key, bounded on all three columns. With
DAWGS v0.8.1 and later, whose key is `(start_id, kind_id, end_id, graph_id) include (id)`, the
condition is the one above: equality on `start_id` and `kind_id` and a range of one value on
`end_id`, which matches exactly the rows an equality does. A b-tree bounds a scan by its leading
equalities and a range on the column after them, so the unique key starts at the triple and stops at
the first entry past it, one descent a probe whether the triple runs into a hub, out of one, or is
absent; the `(end_id, kind_id)` index can bound its scan only by the range on its first column,
which PostgreSQL estimates at a fixed fraction of the table whatever the statistics. DAWGS v0.8.0's
key is `(start_id, end_id, kind_id, graph_id)`, beside indexes on `(start_id, kind_id)` and
`(end_id, kind_id)` that two equalities on node columns would hand an equality and a range of their
own. There the condition is equality on `start_id` and a pair of row comparisons, `(end_id, kind_id)
>= (v.end_id, v.kind_id)` and `<=`: the `(start_id, kind_id)` index cannot use them at all, and the
`(end_id, kind_id)` index can, from its first column, but PostgreSQL estimates a row comparison by
its first column alone, so there the pair counts as a range on `end_id`, while the unique key adds
it to its equality on `start_id`. The column order is read once from the catalog
(`detectEdgeKeyLayout`). The batch travels as three arrays, so the statement's text never changes,
and read-back selects no properties, so from DAWGS v0.8.1 on the unique key, which includes the edge
id, covers the query.

**Probing, not joining.** The first form of this statement joined the batch to `edge`, which left
PostgreSQL the choice of join as well, and it lost that one. The unique key returns rows in
`(start_id, kind_id)` order, so PostgreSQL may merge the batch into a full scan of it, or hash one
side, whenever that looks cheaper than probing, and a merge or hash join joins rows only by the
equalities, leaving the bound on `end_id` a filter of the join. A batch that repeats one `(start_id,
kind_id)` pair then compares every triple with every edge of that pair: on the 1M-node graph under
BloodHound v9.9.0 and PostgreSQL 18, 24,999,000 rows removed for one fan-out batch while edges were
being loaded (1.8 s), and in the analysis phase 7.98 million rows a worker for a batch on about 1.8
million edges (0.8 s), where two read-backs a run (PostLocalGroups and User Role Assignments) passed
their two-minute bound, each a fallback. So the probe runs in a `LATERAL` subquery that `OFFSET 0`
keeps PostgreSQL from flattening into the join: a subquery that refers to the batch can be joined to
it only by a nested loop that runs it once a triple, whatever the statistics, and `OFFSET 0` limits
nothing. Two more details keep the plan's estimate, which PostgreSQL compares with `jit_above_cost`
before compiling a plan, low: about 8 a probe on ordinary statistics. The subquery reads the graph's
own partition, which holds exactly that graph's rows, so the probe binds no `graph_id`: `graph_id`
is the key's last column, after the range on `end_id`, and to bound a scan by it PostgreSQL 18
prices a skip over the `end_id` values in that range, hundreds to thousands a probe (783 on a test
table, 1,913.81 on the benchmark's, both with about 35,000 distinct ends), enough to compile every
batch; a key that puts `graph_id` before a triple column is not used. And `start_id` is bounded by a
range of one value beside its equality, which the b-tree drops at execution but which keeps the
estimate down when the statistics see one start, as they do for an ingest whose first edges all
leave one node. Down, not flat: with one start in the statistics the estimate still grows with the
table, though every probe stays one row and three to four blocks. On PostgreSQL 18 the v0.8.1+ form
plans a 500-triple batch at 4,233 with 50,000 edges, 7,815 with 200,000 and 25,718 with a million;
v0.8.0's at 28,300, 99,921 and 490,518, which compiles (11.5 ms a batch). The probe reads `edge`
filtered by `graph_id` instead only when the partition's name is not known, a defensive path: the
default graph never changes once set, and read-back and hydration both look up its edges
(`defaultGraphPartition`). A key the engine does not recognize keeps the three equalities, in a
plain join, and logs a warning: with no index known to bound all three columns, probing triple by
triple could mean one scan of the table a triple.

`TestEdgeTripleLookupBoundsEveryProbeByTheUniqueKey` loads the ingest's shape, a background,
`ANALYZE`, then a hub of 75,000 edges in and one of 75,000 edges out that the statistics never saw,
on the linked schema and on both key layouts. The old statement read 74,750 rows a probe for a batch
into the hub, 1.8 s on PostgreSQL 18; on PostgreSQL 16, 17 and 18 every batch now reads about four
blocks a probe through the unique key, 0.5-2.6 ms a batch, with no statistics, lagging ones and
fresh ones alike. `TestEdgeTripleLookupProbesEveryTripleOnItsOwn` loads two shapes into both
layouts: the fan-out batch's, one node's 49,999 edges of one kind, whose merge join the plain join
reproduces on PostgreSQL 16, 17 and 18 (24,999,000 rows removed, 1.6-1.9 s); and 420 triples out of
two nodes on 1.7 million edges in the analysis phase's proportions, where the plain join hashes on
PostgreSQL 18 (87,780 rows removed, about 0.25 s) -- not the benchmark's parallel merge join, nor a
timeout -- and probes on 16 and 17; the statement probes once a triple, three to four blocks a
probe, 0.4-0.6 ms a batch, and still does with nested loops disabled, having no other plan.

Edge triples keyed by objectid take their endpoint ids from the objectid results. An objectid that
matches no row any more does not mean its node is gone: a node whose objectid was only rewritten
keeps its id, its row and its edges. Nor does an objectid that matches a row prove that the row is
the node the view knows under it: that node may have been deleted and a new one created under the
same objectid before this read-back ran. So every node the view knows under an objectid of the write,
and that no row read so far is, joins the candidates of
[§12.1](#121-record-the-keys-then-read-back-the-truth) and is re-read by id, with the same
`id = ANY($2)` query as the other candidates; only one that is really absent is tombstoned, with its
edges. A triple with such an endpoint waits for that re-read and is then resolved against
it (`rekeyedTripleKeys`): a re-key changes no node id, so a node that comes back present under the
old objectid is the id the upsert resolved that objectid to, and the triple is queried for it in a
second batch pass. An endpoint that is really gone needs nothing, because its own tombstone takes
its edges with it. What is left is a triple with an endpoint nobody can name: a node the replica has
not applied yet whose objectid another writer has already re-keyed, which PostgreSQL's objectid
lookup and the view are both silent about. The upsert's own new endpoint is one way to be in that
state, and so is an endpoint another write created whose apply has not run yet, since applies run in
the order their calls finish, not the order their writes committed
([§12.1](#121-record-the-keys-then-read-back-the-truth)).

**Rows the view still holds under another id.** A batch is applied when it ends, long after its
flushes have committed. Until then another write can create a row again that the batch has deleted,
a node with the same objectid or an edge between the same endpoints with the same kind, and be
applied first. Published beside the old row, which only the batch's own apply would remove, the new
one would make the replica serve two rows where PostgreSQL's unique keys never allowed two. So
read-back asks about the old one as well, however the new one was found (`rereadReplacedNodes`,
`replacedEdgeIDs` in [`readback_replaced.go`](internal/engine/readback_replaced.go)): the nodes the
view knows under the objectid of any node read back, and any edge it holds with the endpoints and
kind of an edge read back (`View.EdgeIDsOfTriple`, a binary search of the start node's base slots
and a walk of the shorter of the two endpoints' delta lists). They are re-read by id, not
tombstoned outright, because a node may only have been re-keyed; one that was is then followed to
the objectid it has now. When the view holds no such row, which is nearly always, this costs no
query.

**One nameable endpoint: stop inferring, find the edge.** Such a triple is not an unanswerable
question as long as it still has ONE endpoint that can be named, because that endpoint and the edge
kind are two thirds of the edge table's own unique key. So read-back stops reasoning about whether a
committed edge is hiding behind the unnameable objectid and asks PostgreSQL for the edges on the
endpoint it *can* name, with the kind it already resolved (`readBackEdgesByEndpoint`, the last query
of the block above). An edge that comes back names its other endpoint by id, and that node is read
back by id like any other candidate, so the endpoint nobody could name never has to be named at all.
Both the edges and those nodes are then staged.

Nothing about this is a judgment call, which is the point. Everything staged is PostgreSQL's own
committed state, read after the write committed, exactly like every other read-back query, so a
result that covers more edges than the triple asked about is correct too -- a wider set of present
rows restages present rows. And a fan-out that comes back EMPTY is PostgreSQL saying there is no
such edge: the benign outcome for a write that failed before creating its endpoint, and the
deleted-endpoint case for one that committed cleanly. The two no longer have to be told apart, so
this shape needs no fallback at all, whatever the write reported, and the clean commit that used to
cost a reload here no longer does. DAWGS declares `edge (end_id, kind_id) include (id, start_id)`
and, for the other direction, `edge (start_id, kind_id) include (id, end_id)` in v0.8.0 and the
unique key `(start_id, kind_id, end_id, graph_id) include (id)` from v0.8.1, so either direction is
an index-only scan on the graph's own partition.

One endpoint and one kind do not bound a result, though: every user in a domain is `MemberOf` the
same "Domain Users" group, so a hub endpoint can carry hundreds of thousands of edges of one kind.
The query therefore carries a `LIMIT` of one past a cap of 5,000 rows -- the same per-round-trip
budget the objectid lookup that produced its keys works in, and a deliberately conservative one,
since every read-back query runs with the publishing mutex held. A fan-out over the cap stages
nothing and records a fallback instead of a partial set, which is a reload rather than a silently
incomplete answer.

**Neither endpoint nameable: what the write reported still decides.** A triple whose *both*
endpoints are unnameable has no anchor to query on, and there the old split stands. An upsert that
committed cleanly provably created or updated its endpoint nodes, so an objectid matching nothing at
read-back means they were either deleted since (benign -- the cascade takes the edge with the node)
or re-keyed since (the edge exists and cannot be named from here). The engine cannot tell those
apart, so it fails closed, exactly as it already does for a kind id it cannot resolve. A write that
returned an ERROR is the opposite case: an unresolvable objectid is then the expected outcome of a
node that was never created, and since a batch's apply runs whether or not the batch reported an
error ([§5.5](#55-the-write-side)), falling back there would rebuild the replica after every failed
ingest batch carrying relationship upserts. So the driver marks a scope whose batch failed
(`settleBatchOutcome`, `ChangeSet.RecordWriteIncomplete`) and read-back skips those, as it always
did. What remains is narrow: inside a batch that FAILED, a triple whose edge committed and whose
both endpoints are unnameable -- or whose one nameable endpoint is a hub over the cap -- is skipped
with the rest of that batch's keys, so such an edge stays out of the replica until a later write
names it or a full load from PostgreSQL brings it in ([Section 19](#19-limitations)). With a
snapshot directory configured, a restart is not such a load: the shutdown save stamps the replica,
edge still missing, with the watermark it has converged on, and the next startup adopts that file
([§14.3](#143-boot)), so the edge stays missing across restarts until a fallback or a missing or
refused snapshot file makes the engine load from PostgreSQL.

That remainder stays, and the reason is worth stating, because it is also why finding the edge
replaced inferring about it rather than joining it: the obvious narrowings do not survive contact
with how DAWGS flushes a batch. The question read-back would have to answer is "did the chunk
carrying *this* triple flush?", and nothing it holds answers it. Asking instead whether some other
recorded key of the same scope read back present answers nothing at all: read-back holds no
before-image of a keyed row, so a principal that existed before the batch began reads back present
whether that batch landed one row or none -- and re-ingest upserts the same principals over and
over, which makes that the ordinary case. Asking whether a present row is one the view did *not*
know is real evidence the batch committed something, and still decides nothing: a failed batch
flushes its earlier chunks and leaves its last one buffered, so the rows it landed and the endpoint
it cannot name are routinely different upserts. DAWGS flushes a buffer once it passes 2,000 entries
(`defaultBatchWriteSize`) and BloodHound's own ingest commits every 20,000 operations, so a failure
almost always lands behind at least one flush; both narrowings would therefore fall back on the
ordinary failed ingest window, where nothing is missing and a reload is pure cost. Per-chunk
outcomes are not observable from outside either: the wrapper sees only the commits the batch
delegate calls itself, and each of those already gets a scope of its own
([§5.5](#55-the-write-side)). The two failed-batch shapes that refute each narrowing are tests of
their own, beside the one that used to pin the divergence as a measured missing row and now asserts
the edge is served (`TestPartiallyCommittedFailedBatchEdgeIsFoundByItsEndpoint`); the cap's two
sides -- a fan-out of exactly 5,000 edges read and staged, one more falling back -- are a test too
(`TestEdgeFanoutCapFallsBackRatherThanStagingAPartialSet`).

**Endpoints named by another property.** BloodHound upserts a group member SharpHound could not
resolve to a SID (a `DN=` member) with its start identified by `distinguishedname`, not `objectid`,
and the identity values it puts into both endpoints' properties are the structs it parsed the
member into, not strings. The observer records such an endpoint as an *identity key*: one property
name, restricted to plain lowercase identifiers because it is written into the SQL below as a
literal, and the value as DAWGS encodes it into the row (`nodeUpsertIdentityFor`,
`RecordEdgeTripleByIdentity`). Read-back resolves it by asking PostgreSQL two questions before it
looks anything up (`readBackNodesByIdentity`):

```sql
-- the text properties->>'k' yields for each value, computed by PostgreSQL
SELECT u.v::jsonb #>> '{}' FROM unnest($1::text[]) WITH ORDINALITY AS u(v, ord) ORDER BY u.ord
-- could DAWGS's upsert by this property have touched a node at all? (planned, never executed)
EXPLAIN (COSTS OFF) INSERT INTO "node_<graph id>" (graph_id, kind_ids, properties)
       VALUES (0, '{}', '{}') ON CONFLICT ((properties->>'k')) DO NOTHING
-- only if it could: the nodes, through that same unique index
SELECT id, kind_ids, properties, properties->>'k' FROM node WHERE graph_id = $1
       AND properties->>'k' = ANY($2::text[])
```

The first is what lets a struct value be compared at all: jsonb renders an object in a canonical
form of its own, which no Go encoder promises to match, so the engine does not try. The second is
DAWGS's own upsert statement, an `INSERT ... ON CONFLICT` on that expression
(`identityConflictTarget`, pinned against each DAWGS build by
`TestIdentityArbiterProbesDawgsOwnUpsert`, as is DAWGS's refusal to put upserts naming different
identity properties into one statement, `TestDawgsRefusesMixedIdentitySetsInOneUpsert`): PostgreSQL
plans it only when a unique index matches the conflict target and refuses it with `42P10` otherwise,
before touching a row. So a property no unique index covers names no node the write touched, and is
never looked up -- which is what keeps it from scanning the node table under `applyMu`
(`TestIdentityKeyedUpsertReadsBackWhatPostgreSQLHolds` records every property looked up). Planning
that INSERT takes the partition's `RowExclusiveLock`, so during a non-concurrent `CREATE INDEX` on
it such an apply waits until the read-back bound and falls back. Nothing indexes
`distinguishedname`. On a 1,000,000-node partition (1.4 GB) the direct lookup was a parallel
sequential scan reading about 166,000 buffers (1.3 GB): 127-166 ms of execution in `EXPLAIN
ANALYZE`, and 93-158 ms timed through pgx (the best of five runs, in two sessions). The probed path
resolves a `DN=` member's two identities in about 1.0 ms at best and 1.5-1.7 ms on average, timed
through pgx over 20 runs (`identityArbiter`). With an arbiter index, each value matches at most one
row, and a batch that returns more is an error. The triples then get the objectid path's answers
(`identityTripleKeys`): both endpoints resolved are queried by key in the first pass, one resolved
is an endpoint fan-out merged with the others, and neither falls back for a clean commit
(`unresolvableIdentityEndpointFallback`) and is skipped for a failed one. The View is not consulted:
an endpoint PostgreSQL does not name is found through the other endpoint's fan-out, never through
what the replica happens to hold. DAWGS does not in fact execute BloodHound's upsert of such a
member -- it rejects the struct identity, or the mix of identity properties in one flush, before any
SQL, and the batch reports an error -- so in practice read-back finds nothing to stage for it, which
is exactly what PostgreSQL holds; recording a fallback for it instead rebuilt the whole replica
after every upload carrying one (`TestDNMemberUploadKeepsTheReplicaServing`). On the
1,000,000-node benchmark stack, an upload carrying a `DN=` member left the replica serving, with no
fallback and no rebuild, where the previous build fell back and rebuilt it.

Kind names and kind ids are resolved on this same pool, out of the kind table itself (`kindCatalog`,
`pgKindCatalog`), rather than through DAWGS's kind mapper. That mapper answers from an in-process
cache, but a name or id the cache lacks makes DAWGS v0.x re-read the whole kind table through a
connection of BloodHound's pool (v1.0 still takes one for a missing name, and fails the lookup of a
missing id outright) -- the one thing a read-back holding `applyMu` must not ask for, since a
saturated pool then waits for the connection the write itself is holding. The view's own kind table
answers first and costs no query at all; a kind registered since the replica loaded takes one
lookup:

```sql
-- kind names the view does not know
SELECT id, name FROM kind WHERE name = ANY($1::text[])
-- kind ids the view has not seen
SELECT id, name FROM kind WHERE id = ANY($1::int2[])
```

A name the kind table holds no row for is unresolved, and for an edge triple that is treated as "no
such edge", so the worst case is a missed new edge, never a wrong tombstone. The same lookup
resolves every kind a delete's criteria name that the view does not know
([§12.1](#121-record-the-keys-then-read-back-the-truth)). Kind ids the view has not seen before
(kinds registered at runtime) are resolved and added to the segment, together with the kinds found
for criteria; an id the kind table names no kind for is an error, not a skipped entry. A lookup that
fails is a read-back error too: reading the table directly is what tells "never asserted" apart from
"could not be read", which the mapper's single opaque error could not. Any read-back error switches
the engine to FALLBACK.

### 12.4 Apply, step by step

`Engine.Apply(ctx, scope)` ([`apply.go`](internal/engine/apply.go)) first waits for PostgreSQL if the
write's outcome is unknown ([§12.6](#126-a-failed-write-postgresql-is-still-running)); every other
write passes that check at once. The rest runs under the publishing mutex `applyMu`:

1. **Watermark bookkeeping**, always: record this write's counter as processed and settle any failed
   bump; settling one requests a rate-limited load to restore trust ([Section
   13](#13-the-watermark)).
2. **Advance `applyEpoch`**, before any early return, so a concurrent full load knows it may have
   missed a write ([Section 7](#7-loading-the-replica-from-postgresql)).
3. **Feed the boot buffer**, if a startup file load is in progress ([§14.3](#143-boot)).
4. Return if the engine is disabled.
5. **Enter FALLBACK** if there is no change record at all, or it carries a fallback reason.
6. Return if nothing was touched; empty segments are never published.
7. If already in FALLBACK, make sure a recovery load is running, and return.
8. Return if there is no view yet: the startup load will read the post-write state anyway.
9. **Read back** the touched keys and the view's candidates ([§12.3](#123-reading-back)); an error
   enters FALLBACK. The read-back keeps the caller's context values but not its cancellation or
   deadline, and runs under a bound of two minutes of its own (`applyReadBackTimeout`): PostgreSQL
   has finished with the write by now, so its effect can be read whatever became of its caller, and
   a read-back
   failed by a caller that went away (an aborted analysis sink, a disconnected client, a shutdown)
   would otherwise cost a full reload. Past two minutes, the reload the fallback starts is the
   cheaper way to the same state, and every other write is waiting on `applyMu` meanwhile. Once
   the engine is stopping, the read-back gets at most 5 s more (`shutdownReadBackGrace`): the
   shutdown save waits for it on `applyMu`, and a PostgreSQL that stopped answering would
   otherwise hold shutdown for the full two minutes. A read-back cut short there is a fallback, so
   the save skips, as it does for any fallback at shutdown.
10. **Build the segment** (`buildApplySegment`) from read-back's answers alone. The order matters,
    because the segment builder keeps the last state written for each id:
    1. newly seen kinds, including any kind a delete's criteria name that the view did not know;
    2. tombstones: node ids not found, candidates included (with every incident edge in the view),
       and edge ids and triples not found;
    3. the rows that were found, last, so a row PostgreSQL holds overrides any cascade tombstone
       inferred from the possibly outdated view.
11. Create the new view, `current.WithSegment(seg)`, and **warm** it: build its helper structures
    now, on the write path, not in the next reader ([§6.5](#65-the-view-a-base-plus-deltas)).
12. If `BLOODTRAIL_MEMORY_LIMIT` is set and the new view's estimated size exceeds it, enter
    FALLBACK. The load that ends it may have to wait ([§12.5](#125-fallback)).
13. **Publish** the view with one atomic pointer store, and log `bloodtrail: write-through applied`.
14. **Maintenance**: merge the segment stack if it has more than 32 segments, and start a background
    compaction if the delta has grown large ([§14.1](#141-compaction)).
15. **Clean point**: if no write is open, export a PostgreSQL snapshot and pair it with the view
    now current ([§8.4](#84-completing-the-answer)). A write that touched nothing returns at step 6
    through this step too. The connection the snapshot is exported on is made, when one is needed,
    before step 1 and outside `applyMu`.

Only then does the write call return to BloodHound. Because `applyMu` is held across the read-back's
round trip to PostgreSQL, applies happen strictly one at a time. The PostgreSQL writes themselves,
from concurrent callers, still run concurrently; only the replay into memory is serialized.

A panic anywhere in these steps would mean a bug in the engine, after the write has already
committed. `Apply` recovers it (`fallBackOnApplyPanic`): it bumps `applyEpoch`, logs
`bloodtrail: write-through apply panicked` at Error with the stack, enters FALLBACK with the reason
`apply panicked: …`, and returns normally, so the caller is not told that a committed write
failed (and does not retry it), and no query is served from a replica the write never reached. The
bump is what covers a panic in step 1 itself, before Apply's own bump: a load already in flight
would otherwise still be allowed to adopt a snapshot that predates this write, and adopting ends
the FALLBACK.

**Cost.** Measured with `bench/applybench` on a graph of about five million nodes, against the same
writes with `BLOODTRAIL_ENGINE=off`, write-through added **19–34% to write time (about 25% in the
middle of that range)** across the four runs that set and confirmed the benchmark's pass bar. The
enforced bar is 60% (the measured worst case × about 1.75); a later validation run recorded 46%. In
two whole-deployment runs recorded in `bench/shgen/README.md` in September 2026, BloodHound's ingest
took 23% and 30% longer with BloodTrail than with stock PostgreSQL. Measured again in December 2026,
on the 1M-node graph under BloodHound v9.10.1, it took 837 s against stock's 160-166 s, about five
times as long, most of it in the edge read-back's index choice, which is no longer a near tie
between the unique key and an index on one endpoint ([§12.3](#123-reading-back)). With the lookup's
first form, a plain join, it took 722 s under BloodHound v9.10.1, two read-backs a run past their
bound. With each triple probed on its own it takes 297 s under BloodHound v9.10.1, about 1.8 times
stock, and 286 s in each of three runs under v9.9.0, where BloodTrail v0.2.2 took 593-608 s in three
runs and 938-1,018 s in four, with no read-back past its bound. BloodHound moves an ingest from one
stage to the next on its pipeline's tick, so these figures resolve to a few seconds.

### 12.5 Fallback

A write whose effect cannot be expressed as keys or criteria switches the engine to
**FALLBACK**. In FALLBACK every query goes to PostgreSQL (correct, just not accelerated) while one
background task loads a completely fresh replica ([Section
7](#7-loading-the-replica-from-postgresql)). The engine returns to SERVING the moment that load is
adopted, and logs `bloodtrail: fallback exited`. The triggers are:

- **Free-form or retargeted writes.** `Run`, `WipeGraph`, a `SetDefaultGraph` that changes the
  default graph, or keeps one that no published view was loaded from ([§5.3](#53-the-wrapper));
  any `Raw` call in a write transaction; `WithGraph` inside a write path (recorded on the call
  itself, whatever the target); a Cypher `Query` in a write transaction that `cypherMutates`
  classifies as changing data.
  That classifier uses DAWGS's default parser settings, which reject updating clauses, `$parameters`
  and procedure calls alike, so a parameterized read inside a *write* transaction is also classified
  as changing data. That errs on the safe side. A builder `Query` (or a node builder's `Fetch`)
  whose final criteria carry an updating clause is a free-form write too, in any transaction.
- **Builder writes with an unrecognized filter**: a node `Update` or `Delete`, or a relationship
  `Update`, whose filter is not a plain list of ids; a relationship `Delete` whose filter is not
  purely by edge kind; and a kind-only relationship delete that failed in PostgreSQL.
- **Ingest-shaped batch writes with no usable key**: a batch `CreateNode` with neither an id nor a
  text objectid; an `UpdateNodeBy` identified by anything other than exactly `objectid`; an
  `UpdateRelationshipBy` whose endpoints are not each identified by one property with a plain
  lowercase name and a value JSON can encode, or whose edge carries identity properties of its own.
  BloodHound's ingest keys its upserts by `objectid`, and its one other shape, a group member it
  could not resolve, is read back by identity ([§12.3](#123-reading-back)), so in practice these do
  not occur; but an upstream change in how ingest identifies objects would route writes here,
  safely but slowly.
- **A key read-back cannot resolve**: an `UpdateRelationshipBy` that committed cleanly, one of whose
  endpoint objectids matches no row in PostgreSQL and names no node the view holds either -- or,
  for identity keys, which never consult the view, neither of whose endpoint identities PostgreSQL
  names a node for. Read-back records this one itself, after its queries have all succeeded
  ([§12.3](#123-reading-back)); it takes a re-key racing an endpoint the replica has never seen.
- **A delete too large to stage**: a kind-scoped delete whose candidates, with their edges, could
  stage more than the larger of 65,536 entries and a sixteenth of the view's nodes plus edges
  ([§12.1](#121-record-the-keys-then-read-back-the-truth)). Read-back records this one itself,
  before it re-reads anything.
- **Outcomes that are not known**: a commit that fails after the write's code succeeded and wrote
  something, a `Run` or `WipeGraph` whose commit fails, a delete-by-kinds error that may have been
  reported after the delete took effect, a failed batch `CreateNodes`, a failed transaction create
  whose transaction committed all the same, and a batch whose code panicked
  ([§5.5](#55-the-write-side)); and any failed write PostgreSQL has not finished with after 5 s
  ([§12.6](#126-a-failed-write-postgresql-is-still-running)).
- **Kinds changed behind the driver**: a `RefreshKinds` that finds a kind the view names renamed or
  deleted in PostgreSQL, or cannot compare them ([§5.3](#53-the-wrapper)).
- **Writes made through a read transaction** ([§5.4](#54-the-read-side)).
- **A failed watermark bump** ([§13.3](#133-when-a-bump-fails)).
- **Internal failures**: read-back failed, the segment could not be built, the new view would
  exceed the memory limit, or `Apply` itself panicked ([§12.4](#124-apply-step-by-step)). A panic
  in a background rebuild or compaction, and a compaction that fails, enter FALLBACK too ([Section
  7](#7-loading-the-replica-from-postgresql), [§14.1](#141-compaction)).

Ordinary BloodHound use (ingest, analysis, tagging, browsing) does not trigger fallback; the
end-to-end test asserts exactly one full load, at startup, across an install, an ingest and an
analysis run ([§16.3](#163-the-blind-spot-and-the-end-to-end-test)). Deleting most of the collected
data does, by the bound above.

Recovery begins at once, with one exception. A write that takes the view over the memory limit is
often cured by the load, which folds the delta into the base, so the first such load runs at once
too. But a limit that leaves less room above the base than an ordinary write needs is passed by the
next write again, and every write would cost a load of the whole graph. So there is at most one load
for this reason per 10 minutes (`limitPause`): a write that passes the limit again sooner enters
FALLBACK, and its load begins when 10 minutes have passed since the last one did. PostgreSQL answers
meanwhile, and a Warn line, repeated at most every 10 minutes, gives the bytes the view needed, the
limit and the time until the next load. A fallback for any other reason in that time ends the wait
and loads at once. A write that merely finds the engine in FALLBACK does not, nor does a rebuild
asked for to restore trust in the counter.

Recovery retries after 100 ms, doubling up to 30 s between attempts; a load refused by the memory
limit waits 10 minutes, and so does a load that panicked (`loadRetryDelayAfter`), because a panic
that depends on the data recurs on every attempt and the engine serves correctly from PostgreSQL
meanwhile. Both shapes of such a panic count: one on the rebuild's own goroutine, which its recover
records, and one on a load goroutine, which is recovered there and returned as an error of its own
type ([Section 7](#7-loading-the-replica-from-postgresql)) -- the likelier of the two, since
parsing and staging are where the data is touched. A load that fails because the graph is past what
a snapshot can index ([Section 19](#19-limitations)), or because a node has a property no snapshot
can hold ([Section 7](#7-loading-the-replica-from-postgresql)), waits as long, for the same reason.
None of these advances the doubling schedule, so the fast retry is back for whatever outcome comes
next. The startup load and fallback recovery
share one flag, so at most one retry-until-adopted loop runs at a time; when a loop finishes it
re-checks the state, so a write that re-entered FALLBACK just as a load was adopted is not left
stranded. A loop also ends once another adoption has done its job (`rebuildLoopNeeded`): a view is
published, the engine serves, the watermark trust generations agree, and every request for a load
(`startFallbackRebuild` counts them, `rebuildRequests`) has been served by an adoption whose load
began after it -- the last because a snapshot save asks for a rebuild while the engine serves, a
request no serving state records ([§14.2](#142-the-snapshot-file)). It checks before each attempt
and after one that was not adopted, and exits through a re-check that relaunches for a fallback, a
trust generation or a request that arrived as it was leaving (`endSupersededLoop`); a load of its
own still in flight is refused at adoption, under `applyMu`. A loop that ends by adopting its own
load re-checks only the state and the generations, as before: a snapshot save's request counted
after that load began is dropped, and costs that one save until the next refusal asks again.
Before this, a loop running when a manual `RebuildNow` was adopted loaded the whole graph again and
adopted a second time, replacing the View a query had captured -- or, under a stream of writes that
kept refusing its loads, reloaded every 30 s for as long as they lasted
(`TestALoopsLoadIsNotAdoptedOnceAnotherAdoptionEndedTheFallback`,
`TestALoopRefusedByWritesStopsOnceAnotherAdoptionEndedTheFallback`). Only tests and the path
benchmark call `RebuildNow`; in production the loops are the only adopters.

### 12.6 A failed write PostgreSQL is still running

When a context is cancelled or a connection breaks, pgx marks the connection closed and returns to
its caller at once; the request to cancel the statement goes out from a goroutine. PostgreSQL may
finish and commit that statement a moment later. Read back, or loaded, before that moment, the write
is missing, and nothing would ever look for it again: its keys are spent, its counter is accounted
for, and a snapshot file saved from that replica reads as exactly current. An earlier version did
just that. Cancelling a 200-row flush at a random moment, 17 of 276 batches left the replica without
rows PostgreSQL had, and a restart kept them missing.

So the driver marks the write whenever what it was told does not prove that PostgreSQL has finished
(`noteWriteOutcome`, `writeOutcomeProven`). Proof is an `ERROR` from PostgreSQL itself, other than a
connection failure (class 08) or "statement completion unknown" (40003), a `COMMIT` it answered with
`ROLLBACK`, or an error that shows nothing was sent, because the context was already done. pgx's own
`SafeToRetry` is no such proof: it is also true of the "conn closed" a sent `COMMIT` gets when the
connection breaks. A panic proves nothing. Nor does the result of a builder's `Delete`, `Update` or
updating `Query` in a batch or a read transaction, because DAWGS returns nil for some that failed.

`Apply` holds a marked write back until PostgreSQL has finished with it (`fenceWrite`,
[`write_fence.go`](internal/engine/write_fence.go)). Nothing on the client's side knows which server
process ran the statement, so the wait asks the server. `pg_locks` lists every open transaction and
the tables it has locked, and `pg_stat_activity` what it is doing. 250 ms after the failure, time for
a statement still on its way to arrive, the engine looks once and picks the transactions that could
be the abandoned one; it then looks again, every 10 to 200 ms, until each of those has ended. A
transaction could be it if it is running a statement that began since the write did, unless two
looks in a row find it only reading. One that is idle could not, even with changes uncommitted: a
connection that failed is never used again, so its process had at most one more statement to run.
This takes no lock, is not held up by readers, by a transaction the caller keeps open, or by writers
that keep arriving, and needs no knowledge of the connection. PostgreSQL makes a commit visible
before it releases the transaction's locks, so what is read afterwards holds the write if it
committed. A failed batch then reads back its keys as usual, without a reload.

The wait is on the calling goroutine and ignores the caller's cancelled context, so it is bounded:
after 5 s, or 2 s once the engine is stopping, the write is **deferred** (`deferWrite`). The engine
enters FALLBACK at once, the write's counter stays in flight, so no snapshot file is written
([§13.1](#131-the-counter)), a load already running is refused at adoption, and none begins
(`epochForLoad`), until a background task has seen the transaction end and applied the write, as a
reload (`confirmDeferredWrites`). A process that stops first leaves that to the next one, whose
first load waits for the transactions writing the graph when it starts (`awaitOrphanedWrites`), as
it must after a process that was killed. A snapshot file needs no such wait: the abandoned write's
counter value is past the file's stamp ([§13.2](#132-what-it-proves)).

Any other write that PostgreSQL answered, successful or not, pays one comparison. The query-level
writes whose result proves nothing pay the 250 ms even when they succeed; BloodHound makes none
outside its one-time migrations.

**Code.** [`write_outcome.go`](write_outcome.go): `noteWriteOutcome`, `writeOutcomeProven`.
[`write_fence.go`](internal/engine/write_fence.go): `fenceWrite`, `awaitWriters`, `mayCommit`,
`serverTransactionsSQL`, `deferWrite`, `confirmDeferredWrites`, `epochForLoad`,
`awaitOrphanedWrites`, `AwaitOpenWrites`.
[`apply.go`](internal/engine/apply.go): `Apply`, `fallBackOnApplyPanic`,
`buildApplySegment`, `kindLookup`, `tombstoneNodeWithCascade`, `viewCandidates`,
`collectViewCandidates`, `enterFallback`, `startFallbackRebuild`, `runFallbackRebuild`,
`rebuildLoopNeeded`, `endSupersededLoop`.
[`limit_pause.go`](internal/engine/limit_pause.go): `limitPause`, `enterFallbackOverLimit`,
`waitOutLimitPause`.
[`changes.go`](internal/engine/changes.go) (`ChangeSet`),
[`changes_scope.go`](internal/engine/changes_scope.go) (`WriteScope`),
[`readback.go`](internal/engine/readback.go) (`readBack`, `rereadByID`, `resolveCriteriaKinds`,
`resolveKindIDs`, `resolveUnknownKinds`, `kindCatalog`, `pgKindCatalog`),
[`readback_identity.go`](internal/engine/readback_identity.go) (`readBackNodesByIdentity`,
`identityArbiter`, `identityComparisonTexts`, `identityTripleKeys`),
[`readback_replaced.go`](internal/engine/readback_replaced.go) (`rereadReplacedNodes`,
`replacedEdgeIDs`).
[`write_observer.go`](write_observer.go): what each observer records
(`recordBatchCreateNodeIdentity`, `recordNodeUpsertIdentity`, `recordRelationshipUpsertIdentity`,
`nodeIDsFromCriteria`, `relationshipDeleteScope`, `edgeKindsFromCriteria`, `cypherMutates`).

---

## 13. The watermark

A saved copy of the replica ([§14.2](#142-the-snapshot-file)) is only safe to use after a restart if
BloodTrail can *prove* it contains every write PostgreSQL has. The watermark is that proof
([§2.8](#28-data-structure-toolbox) explains the idea of a counter as proof). It has three parts: a
counter that every write through BloodTrail's driver increments, a *lineage* that names the run of
counter values the counter is in ([§13.5](#135-the-lineage)), and, as a backstop, the positions of
PostgreSQL's id sequences ([§13.6](#136-rows-inserted-behind-the-counter)).

### 13.1 The counter

The driver creates a one-row table at startup if it is missing:

```sql
create table if not exists bloodtrail_watermark (
    id smallint primary key default 1 check (id = 1),
    counter bigint not null default 0,
    updated_at timestamptz not null default now());
insert into bloodtrail_watermark (id) values (1) on conflict do nothing;
```

In a statement of its own, it then gives the table its `lineage` column ([§13.5](#135-the-lineage))
if the column is missing:

```sql
do $$
begin
    if not exists (select 1 from pg_attribute
                   where attrelid = to_regclass('bloodtrail_watermark')
                     and attname = 'lineage' and not attisdropped) then
        perform set_config('lock_timeout', '2s', true);
        alter table bloodtrail_watermark
            add column if not exists lineage uuid not null default gen_random_uuid();
    end if;
end
$$;
```

The catalog check comes first because `ALTER TABLE` takes an exclusive lock before it ever gets to
`IF NOT EXISTS`: run on every start, it would queue BloodHound's startup behind any reader of the
table, such as a `pg_dump`, which holds every table for as long as it runs. With the check, only the
one start that actually adds the column takes that lock, and it gives up after two seconds. The
column is added separately from the counter so that a database that cannot add it
(`gen_random_uuid()` needs PostgreSQL 13) loses only the snapshot file, never the counter: that
start logs `watermark lineage DDL failed` at Warn, and no file is written or adopted until a later
start adds the column.

Every write through BloodTrail's driver that changes the graph increments it **before its own change
reaches PostgreSQL**: once per write scope (a transaction or batch, or each part of one that code
commits mid-way), at its first changing call (`ensureBumped` in
[`write_observer.go`](write_observer.go)):

```sql
update bloodtrail_watermark set counter = counter + 1, updated_at = now()
 where id = 1 returning counter
```

The increment runs as **its own statement, committing immediately**, not inside the write's
transaction. That is deliberate: the counter must move even for a write that later fails or rolls
back, or a crash at the wrong moment could leave a change in the database with no trace in the
counter. It runs on the write path's own small pool ([§5.2](#52-registration-and-open)), because
the write usually holds a connection from BloodHound's pool already: drawing a second one from that
pool made writers wait on each other once it was saturated, failing every write that had a
deadline (and losing trust in the counter) and hanging those that had none. It does not run on the
write's own context either, but on one that keeps the context's values and drops its cancellation
and deadline, under a bound of 5 s of its own (`bumpWatermarkTimeout`): a write that begins after
its caller has gone away, such as an API client that disconnected or an analysis sink that was
aborted, is never sent, and failing its bump on that context counted as a real failure
([§13.3](#133-when-a-bump-fails)) for a write that did nothing. Each bump returns a unique,
strictly increasing number that belongs to that write. A write that turns out to have had no effect
is recorded as "finished, nothing to apply" (`ResolveAbandonedWrite`).

The engine tracks two things in memory:

- `inflightBumps`: bumps whose writes have not resolved yet. A bump is counted here *before* its
  `UPDATE` is sent, so there is no moment at which it has committed without being counted, and it
  leaves only once PostgreSQL has finished with its write: one that failed with its outcome unknown
  stays in flight until that is certain
  ([§12.6](#126-a-failed-write-postgresql-is-still-running));
- `appliedWatermark`, a ledger (`watermarkLedger`) of the counter values this process can account
  for: every value up to the first gap, plus the runs of values resolved out of order above it. A
  value is accounted for when this process resolved the write that bumped it (applied, or
  abandoned), or when an adopted load covers it (below).

The watermark is **converged** when, read in this order, PostgreSQL's counter is some value P, no
bump is in flight, and the ledger accounts for every value up to P (`readWatermarkConvergence`,
`watermarkConverged`). A bump of this process that committed at or below P was counted before it
was sent, so a zero in-flight count means it has resolved, and it was recorded in the ledger before
it left the in-flight count. The contiguous ledger, not the highest value resolved, is what makes
the last check sound. Counters are handed out in bump order, not resolved in it, and not every
value is this process's: a value another BloodTrail server bumped, or one whose bump response this
process lost, is never resolved here. An earlier version compared PostgreSQL's counter with the
highest value resolved, which reached the counter as soon as any later write resolved, absorbing
every such value beneath it, so a file could vouch for a write its replica never saw.

Values this process never resolves are accounted for only by an adoption. A full load reads the
counter inside its own repeatable-read transaction ([Section
7](#7-loading-the-replica-from-postgresql)), and adopting it raises the ledger to that counter, in
one step that convergence reads cannot see half done (`adoptRebuiltViewAndRebase`): the load holds
every write whose counter value is at or below it, except writes still in flight at that moment,
which, if they are this process's own, are still counted in `inflightBumps`
([§13.4](#134-one-writer) covers another server's). Adopting a snapshot file raises the ledger to
the counter the file plus its replayed writes was proven complete for ([§14.3](#143-boot)).

### 13.2 What it proves

A snapshot file is stamped with the counter value **N** that was current, and converged, when its
contents were captured, and names the lineage its replica was loaded in. Every write through
BloodTrail's driver increments the counter before it has any effect, so within one lineage any such
write the file could be missing carries a number greater than N. At startup, BloodTrail reads
PostgreSQL's counter **P** and its lineage together, in one statement. Three refusals come before
the counter is even weighed (`fileRefusal`): a file from any other lineage
([§13.5](#135-the-lineage)); one stamped ahead of where the counter stood when this process started,
as a restored backup usually leaves it; and one whose id-sequence positions show rows inserted
behind the counter (both [§13.6](#136-rows-inserted-behind-the-counter)). Otherwise, if BloodTrail
can account for every number from N+1 to P as a write it observed itself and can replay, the file
plus those replays is complete. If it cannot, the file is not ([§14.3](#143-boot)).

The counter proves the graph's rows complete, not the kind table: a kind inserted with plain SQL
moves no counter, as BloodHound v9.10's startup does for the two edge kinds it adds. So the adoption
also reads PostgreSQL's kind table and merges it into the file's ([§14.3](#143-boot)).

### 13.3 When a bump fails

If the increment itself fails (for example, the database briefly refuses the `UPDATE`, or does not
answer it within its 5 s bound), the write still goes ahead: a failed bump never blocks BloodHound.
But that write will reach PostgreSQL uncounted, so the engine:

1. logs `bloodtrail: watermark bump failed`;
2. **deletes the snapshot file** (`snapshot file invalidated`), since its stamp would otherwise
   still match PostgreSQL's counter after a hard stop, and a later startup could adopt a replica
   missing this write. The deletion is made durable: the directory is synced after the unlink, so a
   power loss cannot bring the file back;
3. records a fallback on the write, so its apply switches the engine to FALLBACK and a fresh load
   restores trust.

A save already under way can race such a failure: its file can land after the failure removed the
old one, stamped with the counter the uncounted write never moved and missing that write's rows. So
a save checks, once its file is in place, whether any bump has failed since it checked its
preconditions, and if one has, it removes its own file (`snapshot file not written`, Warn, reason
`a watermark bump failed while the file was being written`, followed by
`snapshot file invalidated`). Whichever removal comes last, no such file survives.

**A row that is gone.** A bump that finds no row to update, or no table, fails like any other, but
no later one would succeed either: somebody dropped or emptied the table under the running server,
and only the next start would have made it again. Until then every write would enter FALLBACK and
cost a full load. So the load that follows such a failure first makes the table and the row again
(`recreateLostWatermark`), which leaves the loss at the cost of one load, and logs that at Warn. The
row always gets a lineage of its own ([§13.5](#135-the-lineage)), because nothing counted what was
written while it was missing: no file saved before is accepted again. Its counter starts 2³² above
the highest value this process has seen, so that no value is given out twice even if another server
had counted on. Two servers that do this at once end with one row, since the primary key admits only
one; the second finds a lineage it does not know and leaves the row as it is. If both create the
table at the same moment, PostgreSQL can refuse the slower one in spite of `IF NOT EXISTS`; that one
tries again and finds the table, here and at start (`createWatermarkTable`). If somebody puts the
old row back instead, from a dump say, its lineage is one that old files name, so it is replaced. An
engine that is off, or whose DAWGS version is not confirmed, runs no load and makes nothing here.

The engine also keeps three generation counters for failures (occurred, settled, and resolved by a
load that started after the settle). It trusts its own freshness only when the three agree, the
watermark is converged, and it is SERVING; this trust is computed on demand, never stored. To clear
a settled failure while still serving, it may start a full load on its own, at most once every
30 seconds.

### 13.4 One writer

The counter detects a *second BloodTrail-enabled server* writing to the same database: its numbers
leave gaps this server cannot account for. A running server then refuses to save its snapshot file
(`snapshot file not written`, Warn, with a reason that begins
`the watermark counter holds values this process never resolved`, quoted in full in
[Appendix B](#appendix-b-log-messages), and the attributes `pg_watermark`, `resolved_through` and
`resolved_exactly`) until a load it adopts has read the other server's writes. The refusal asks for
that load itself, through the same once-every-30-seconds request a settled bump failure uses
([§13.3](#133-when-a-bump-fails)), since nothing else this process does would ever account for
those values. That is not free in this deployment: each refused save can start a full load, so a
database two servers keep writing pays one extra in-memory copy of the graph per 30 s at worst,
where the refusals alone used to cost nothing. A file is rejected at the next startup when the
buffered writes cannot cover the gap ([§14.3](#143-boot)).
That is the limit of what one process can see of another: a load covers another server's counter
value even when that server's own write had not committed yet when the load read the database, so it
is a detection, not a coherent cluster. (A single server meets the same case after a restart, when a
statement of its previous process is still running, and there the first load waits for it,
[§12.6](#126-a-failed-write-postgresql-is-still-running).) Writes made to PostgreSQL by anything
else (`psql`, the stock BloodHound image, BloodHound's migrator) never touch the counter. A running
replica cannot see them at all; like any cache, it cannot see what bypasses it. What keeps them from
hiding behind a *saved* file whose counter still matches is the lineage, which the installer ends
and anything else that writes the graph must end ([§13.5](#135-the-lineage)), and, for inserts, the
id-sequence check ([§13.6](#136-rows-inserted-behind-the-counter)). The supported deployment is
**one BloodHound API server per database**.

### 13.5 The lineage

The counter proves a file complete only against writes that increment it, and only BloodTrail's
driver increments it. Anything else that writes the graph changes PostgreSQL without moving the
counter: the stock BloodHound image that `bloodtrail rollback` restores, BloodHound's Neo4j
migrator, the `TRUNCATE` behind `bloodtrail install --replace-postgres-graph`, or a different
database behind the same snapshot directory. A file stamped with the counter's unchanged value would
then read as exactly current. The boot would adopt it and serve a graph PostgreSQL no longer holds,
and nothing would ever correct it, because every later save would stamp the same stale replica
again.

A counter value therefore means something only within its **lineage**: a random UUID kept in the
counter's row, naming the run of counter values the table is currently in. Every snapshot that may
end up in a file records the lineage its contents were read in: with a snapshot directory
configured, the full load reads it inside the same repeatable-read transaction as the graph
([Section 7](#7-loading-the-replica-from-postgresql)), `Fold` carries it over, and the file stores
it. So a file names the lineage its replica was loaded in, never the one PostgreSQL holds when the
file is saved. (A BloodTrail still running when a lineage ends would otherwise stamp its next
file with the new lineage, vouching for writes it never saw. The installer's statement also
increments the counter, a value that BloodTrail never resolves, so it saves nothing more until a
load it adopts brings in the new lineage; only an end that leaves the counter alone, like the
operator's statement below, still lets it save, which is why the file names the lineage its
replica was loaded in.) The boot adopts a file only while PostgreSQL is still in that file's
lineage, and a replica whose lineage could not be read is never saved.

A lineage ends by being replaced with a fresh random UUID, never reused, so no counter value from
before can vouch for anything after:

- a table created from scratch, in a new or reset database, gets a lineage of its own from the
  column's default, and so does a table or row that a running server makes again after losing it
  ([§13.3](#133-when-a-bump-fails));
- the installer ends it around every stretch in which the stock image owns the graph
  ([§18.3](#183-the-installer)): `bloodtrail rollback` once the original image is running again
  (also when that restart fails), `bloodtrail install` right before it writes its override and the
  driver row, with which anything could start BloodTrail, and `--replace-postgres-graph` in the same
  transaction as its truncate. One rollback path ends it earlier: when rollback leaves the restart
  to the operator ([§18.3](#183-the-installer)), BloodTrail is still running when the lineage ends.
  It saves nothing from then on, for the reason above, unless a load it adopts before the operator
  restarts reads the new lineage; a file saved after that would name the new lineage. An install
  ends the lineage again, so a reinstall never adopts such a file, but a BloodTrail image started by
  hand after the stock image has written the graph could. So on that path rollback tells the
  operator to end the lineage again once the original image is running, or to delete the snapshot
  file before starting BloodTrail any way other than `bloodtrail install`.

The installer's statement leaves a database without the table untouched, since BloodTrail never ran
there; it increments the counter, which is what makes an engine from before lineages refuse its
file; and it replaces the lineage when the column exists. A snapshot directory on a persistent
volume therefore never hands a reinstalled BloodTrail a file the stock image has since written past.

Anything else that writes the graph outside BloodTrail takes on the same obligation: before
BloodTrail loads again, end the lineage,

```sql
update bloodtrail_watermark set lineage = gen_random_uuid();
```

or delete the snapshot file. That includes `psql`, the stock image started by hand, BloodHound's own
tool API switching a running server to the plain `pg` driver (`/graph-db/switch/pg`), and restoring
a database backup, even one that restores the very lineage a file names: the bump commits in a
transaction of its own before the write it guards, so a dump taken while writes land can hold
counter N without write N, and a file stamped N would vouch for a write the restored database never
saw. A restore that leaves the counter *behind* a file's stamp is refused at the next boot as a
backstop ([§13.6](#136-rows-inserted-behind-the-counter)), and so is one that leaves it above the
stamp, but one that leaves it exactly at the stamp cannot be told apart from a quiet restart, so
ending the lineage remains the operator's obligation.

### 13.6 Rows inserted behind the counter

As a backstop for the commonest of those writes, each file also records where PostgreSQL's `node`
and `edge` id sequences stood when it was saved: the last value each has handed out, 0 for one never
used. The save reads them only once the counter has proven converged, and after it, so every insert
the counter counts is already behind them. `Start` records the counter and both positions, in one
statement, before `Open` returns, and so before this process can write anything.

At boot, a file is refused
(`rows were inserted since the file was written by a writer that did not advance the watermark`)
when the counter recorded at start equals the file's counter but either recorded position differs:
nothing BloodTrail counts was written since the file was saved, yet something drew new ids. Writes
BloodHound makes through BloodTrail at boot draw from the same sequences but do not trip the check,
because they come after the start positions were recorded.

A file is also refused when the counter recorded at start is *behind* the file's counter
(`the watermark counter was behind the file's stamp when this process started`, with the attributes
`file_watermark` and `start_watermark`): PostgreSQL went back since the file was written, as a
restored backup whose lineage nobody ended does. Without this check, a write made at boot could
bump the counter back up to the file's stamp and make the file look current, although PostgreSQL
had lost rows the file holds (`counterBehindFile`).

And a file is refused when the counter recorded at start is already *past* the file's counter
(`writes were counted after the file was written and before this process started`, with the same two
attributes; `writesBeforeStart`). The numbers in between belong to a process that ended without
saving, after a crash for example, or to another server. This process never saw those writes and
never will, so it goes to PostgreSQL at once instead of reading the file and then waiting for them.
Its own writes cannot trip the check, since they all come after the start counter was recorded.

The check is sound only as a refusal. It sees inserts, not updates or deletes, which leave the
sequences where they were, and only inserts made after the save read the positions it stamps: one
made earlier, while the saving process was still running, is already behind them. So it does not
replace ending the lineage. A sequence that moved for any other reason (a reset, a crash that let
PostgreSQL skip ahead, a second BloodTrail process writing while this one started) costs a rebuild,
never a wrong adoption. If the start state cannot be read within 5 s, none of these checks
has anything to compare against, so that boot adopts no snapshot file at all
(`where PostgreSQL stood when this process started could not be read`) and rebuilds from
PostgreSQL; the failed read says so at Warn. Refusing costs a load, where adopting a file no
check could weigh risks serving rows PostgreSQL does not hold.

**Code.** [`watermark.go`](internal/engine/watermark.go): `BumpWatermark`, `ReadWatermark`,
`AdvanceWatermark`, `ResolveAbandonedWrite`, `NoteWatermarkBumpFailure`, `WatermarkTrusted`,
`watermarkLedger`, `readWatermarkConvergence`, `watermarkConverged`, `adoptRebuiltViewAndRebase`,
`watermarkLineageDDL`, `ensureWatermarkTable`, `recreateLostWatermark`, `readWatermarkAndLineage`,
`captureStartState`, `counterBehindFile`, `writesBeforeStart`, `insertedSinceFile`, `fileRefusal`.
[`writepool.go`](internal/engine/writepool.go): `writePathPool`.
[`load.go`](internal/engine/load.go): `loadSnapshot`. [`write_observer.go`](write_observer.go):
`ensureBumped`. [`dbswitch.go`](internal/dbswitch/dbswitch.go): `endLineageSQL`,
`EndWatermarkLineage`, `ClearGraph`.

---

## 14. Compaction, the snapshot file, and boot

### 14.1 Compaction

Every applied write adds a segment, and reading through segments costs time proportional to their
total size on each new view, so they must periodically be folded back into a fresh base.

- **Too many segments.** When a view has more than 32 segments, `Apply` immediately replaces them
  with one merged segment over the same base, and warms the new view before publishing it, as it
  does every view it publishes. This only bounds the *number* of segments. While a compaction
  runs, only the segments added since it started are counted and merged: replacing the ones being
  folded would discard the fold, and on a large graph, where a fold takes tens of seconds, writes
  that keep coming would then discard every one.
- **Too much change.** When the segments together describe more than `BLOODTRAIL_COMPACT_ENTRIES`
  changed entries (default 65,536) or more than `BLOODTRAIL_COMPACT_BYTES` (default 512 MiB), a
  background goroutine runs `Fold(base, segments)` ([§6.7](#67-fold)) outside the lock. Writes keep
  arriving and adding segments while it runs. The bytes are what the segments keep in memory, the
  segments a merged one refers to included ([§6.4](#64-segments-the-write-through-deltas)), so
  merging the stack does not reset them. New or changed entities normally reach the entries bound
  first, since the byte default allows 8 KiB for each. The byte bound is for uploads that keep
  rewriting the same nodes: they add few entries, but every one that also wrote something no later
  upload rewrites keeps all its replaced property bags in memory. Re-uploading 1,500 user-sized
  nodes plus one new one each time, the default compacts about every 290 uploads.
- **Adoption**, under the lock, discards the result if the base was replaced meanwhile (by a full
  load), if the engine left SERVING, or if the segments it folded are no longer exactly the start of
  the current stack. Otherwise the segments added during the fold are merged into one segment,
  together with the fold's pending edges ([§6.7](#67-fold)) beneath them, and placed on the new
  base, which works because segments identify things by database id. An edge whose endpoint has
  not arrived yet thus stays in the delta, invisible, until the endpoint's write lands, instead of
  being lost; how many were carried is reported as `carried_edges` on the `compaction finished`
  line, because the delta that triggered the fold looks the same from outside whether or not
  anything was carried. An endpoint that *never* arrives is carried by every fold, so the delta
  never empties on its own; the save that follows recognizes that delta and asks for one rebuild
  rather than leaving it there ([§14.2](#142-the-snapshot-file)). The new view is warmed and
  published, and the snapshot file is written ([§14.2](#142-the-snapshot-file)).
- **A fold that fails** would fail the same way for every later write: the base and delta together
  hold more than a snapshot can index ([Section 19](#19-limitations)). It logs
  `bloodtrail: compaction failed` at Warn and enters FALLBACK (`foldFailed`), whose load starts from
  what PostgreSQL holds now, without the delta or anything only its replaced states still named. If
  that load fails for the same reason, it is retried every 10 minutes ([§12.5](#125-fallback)), and
  queries stay with PostgreSQL. A failure is only logged as `compaction discarded` if the base was
  replaced meanwhile, the engine had already left SERVING, or it is stopping.
- **A panic** while folding or adopting is recovered (`foldAndAdoptCompaction`): it logs
  `bloodtrail: compaction panicked` at Error and enters FALLBACK, instead of ending the process.
  The snapshot save that follows an adoption is outside that recovery on purpose: it releases the
  publishing lock without a deferred unlock, so recovering a panic from inside it could leave the
  lock held for good.

The default of 65,536 entries comes from the measured cost of reading through a delta: at about 290
ns per entry, it caps the delta-proportional part of that cost near 21 ms per new view, the same
order as the write's own work. The previous default of 1,000,000 allowed about 300 ms. One
`bench/applybench` ingest repeat (12,000 writes of a node and an edge, so 24,000 entries) stays well
below it, so in normal use compaction is rare. A fold at five million nodes takes about 26 s,
roughly half a full load from PostgreSQL, because it re-parses no JSON and queries no database.

### 14.2 The snapshot file

With `BLOODTRAIL_SNAPSHOT_DIR` set, the replica is saved to `<dir>/graph-<graphID>.btsnap`:

- on a **clean shutdown**, where `Close` folds the current view and writes it. The shutdown itself
  cancels the writes that are running, and no file is written while one of them is unresolved, so
  `Close` first gives them up to 2 s (`AwaitOpenWrites`,
  [§12.6](#126-a-failed-write-postgresql-is-still-running)). BloodHound hands
  `Close` a context that is already cancelled, so the save runs on a detached context, with a 5 s
  limit on its database reads (the counter, then the id-sequence positions it stamps the file with);
  before that was fixed, every shutdown save silently failed. A live BloodHound always has a delta,
  so this fold is the ordinary case, not an exception — but a fold that reports a *pending* edge
  (endpoint in neither the base nor any segment, [§6.7](#67-fold)) refuses the save and writes
  nothing, logging `snapshot file not written` at Warn. The file would otherwise be short of that
  edge while its stamp is the converged counter that already counts the edge's write, so the next
  boot would find it exactly current and adopt it. Dropping the edge is very probably right —
  PostgreSQL matches no pattern through it either — but where it is not, the row is missing from
  every boot that adopts the file, which is the one outcome this feature exists to rule out, and
  nothing in memory tells the two apart. The cost is one full load at the next boot, and only in
  that already-anomalous case;
- after each **adopted compaction**, unless more writes have arrived since, or the compaction
  carried an edge still waiting for its endpoint (either leaves the adopted view with a segment).

For the first of those, the skip is a short wait, logged at Debug: the next compaction folds those
writes into the base and its own save writes the file. For the second it is only a wait while the
endpoint is still coming. An endpoint that never arrives is carried by every fold, so the delta
never empties, and the skip used to repeat for the rest of the process's life — no file written
again, and a full PostgreSQL load at every restart. The save therefore checks whether the delta
holds *nothing but* edges whose endpoints cannot be resolved, which is exactly the delta a fold
hands back unchanged however often it runs, and in that one case logs `snapshot file not written`
at Warn and asks for a rebuild (rate-limited to one per 30 s, the same limiter a save refused over
an unaccounted counter goes through, [§13.4](#134-one-writer)). A rebuild loads the replica from
PostgreSQL with an empty delta, so saves resume.

That it asks PostgreSQL, rather than dropping the edges, is the point. A save is only ever
attempted at an instant where the counter has converged and no write was applied during the probe
(below), which proves every write PostgreSQL has accepted has already been applied — so an
endpoint missing *there* is not a write still on its way. It is an id PostgreSQL has no node row
for (its edge table has no foreign key to `node`), in which case PostgreSQL serves no path through
that edge either and dropping it would be right; or it is a row PostgreSQL does hold that some
applied write's own change set never named, in which case the replica is already missing it, the
carried edge is what heals when a later write names that node, and dropping it would make a missing
row permanent. Nothing held in memory tells the two apart. A rebuild is correct for both, and its
cost when it was not needed is one load instead of one per restart. The edge whose endpoint arrives
late is untouched: its write's bump is still in flight, so the counter has not converged and the
save is refused before the delta is ever examined.

A file is written only when the engine can prove the replica complete (SERVING, trusted, watermark
converged, [§13.1](#131-the-counter)), no write was applied while the counter was being read, the
id-sequence positions could be read right after the counter, and the lineage the replica was loaded
in is known, so a shutdown in the middle of recovery cannot save a stale replica with a
perfect-looking stamp. A counter holding a value this process never resolved, while none of its own
writes is in flight, refuses the save with a Warn that says so ([§13.4](#134-one-writer)). The
lineage written is always the one the replica's base was loaded in, carried through every fold,
never the one PostgreSQL holds at save time ([§13.5](#135-the-lineage)). A save that lands its file
after a watermark bump failed removes it again ([§13.3](#133-when-a-bump-fails)).

**Format** (version 3, little-endian):

```
magic "BTSNAP\0" · version · graph id · watermark · lineage (16 bytes) · node-id sequence ·
edge-id sequence · N · E · number of node-kind entries
GraphIDs · OutOffsets · OutTargets · OutKinds · OutEdgeIDs
InOffsets · InTargets · InKinds · InEdgeIdx · KindOffsets · NodeKinds · edgeIDPerm
kind table · property names · property entries (19 bytes each) · node offsets · arena
multi-graph flag · dropped-edge count · CRC32 of everything after the magic
```

Everything from the version through the edge-id sequence is the file's *header*. Version 2 added the
lineage and the two sequence positions ([§13.5](#135-the-lineage),
[§13.6](#136-rows-inserted-behind-the-counter)). Version 3 added the entry kind for a number stored
in a non-canonical spelling ([§6.2](#62-node-properties)). An older file is refused as a version
mismatch, which costs an upgraded deployment one ordinary rebuild: a version-1 file records no
lineage, so nothing can prove it belongs to the lineage PostgreSQL is in now, and a version-2 file
calls every number canonical, which would let the planner serve reads of a property it must
decline.

The format records no DAWGS dialect, and needs none: it holds stored values (a number as its
`float64`, marked when its spelling is not canonical; a list or object as its JSON text) and kinds,
not answers, so a file is served under the dialect of the build that adopts it. A file a
BloodHound v9.9 image saved and a v9.10 image adopts answers by the v1.0 rules, and the kinds v9.10
added are merged in at boot ([§14.3](#143-boot)).

Only the packed arrays are stored; every derived structure is rebuilt on load by the same
`finalizeDerived` used after a fresh build. The file is written to a temporary file (readable only
by its owner, since it contains every property), flushed to disk, and renamed into place, so a crash
never leaves a half-written file under the real name; the directory is then synced, so the rename
itself survives a power loss (an error there is reported as `snapshot file write failed`, with the
complete file already in place; a filesystem that cannot sync directories at all counts as synced).
A leftover temporary file is removed at the next startup. Loading checks every count and length
against the bytes the file still holds before allocating anything for it, so a flipped bit in a
count is refused without a large allocation (before this, one flipped high bit could ask for about a
terabyte, before the checksum was even read). It then verifies the checksum, and **validates the
structure** (`validateSnapshotStructure`): array lengths, offsets that only increase, database ids
in strictly ascending order, indexes and property ids in range, arena references in bounds, each
property name registered exactly once, and each node's property entries in strictly ascending
property-id order, which the property lookup binary-searches; the reverse adjacency naming every
forward edge exactly once, under that edge's target and with its source and kind; the edge-id
permutation in strictly ascending edge-id order, which `EdgeByID` binary-searches; and each list or
object value's text being JSON of that shape, which every read decodes. A checksum proves the bytes
are the ones written, not that they describe a valid graph, so any failure rejects the file. Each
check is one pass over the arrays or the arena it covers; list and object values whose text spans
add up to more than the arena holds, which no writer produces, are refused as soon as their running
total passes it, so the JSON pass stays linear even for a forged file. The last three checks were
added once it was shown that a file edited with its checksum recomputed could otherwise still
mislead. Measured on 5 million edges, they cost about 28 ns per edge and 1.7 ms per MiB of list and
object text: roughly 1.4 s more boot time for the edges of the 49-million-edge graph below. The
header can also be read on its own, without the rest of the file. The checksum does not vouch for it
until the whole file has been read, so the boot uses the header only to refuse a file early
([§14.3](#143-boot)), never to trust one.

At about 4.9 million nodes and 49 million edges the file is about 3.9 GiB; saving takes 27–30 s,
reading it 8–9 s, and a startup from the file 10–14 s, against 45–51 s for a full load. The
shutdown save starts only once BloodHound has stopped its daemons, which it allows up to a minute,
and Docker kills a stopping container 10 s after asking by default, so the installer's override
gives the `bloodhound` service a 120 s `stop_grace_period` (`stopGracePeriod`,
[§18.3](#183-the-installer)). A save the kill cuts short leaves no file behind, since the file is
written to a temporary name and renamed, and costs the next boot a full load.

### 14.3 Boot

At startup the engine runs one boot goroutine ([`boot.go`](internal/engine/boot.go)):

1. **Wait for the default graph.** `Open` must return before BloodHound can name its default graph,
   which only its `AssertSchema` (or, with its migrations disabled, its `SetDefaultGraph`) does, so
   every startup polls briefly (every 100 ms, logged as `boot load waiting for the default graph`).
   `SetDefaultGraph` writes nothing and replaces no replica, so it settles as a write with no effect
   ([§5.3](#53-the-wrapper)), recorded in the boot buffer below by its counter alone. Recording a
   fallback for it, as the driver once did, rejected the file on every such start
   (`TestOpenWithMigrationsDisabledLoadsSnapshotFile`).
2. **Confirm the dialect.** The startup self-check ([§5.2](#52-registration-and-open)) runs now
   that DAWGS's schema exists, unless a load already decided it. A rejection turns the engine off
   for good and ends the goroutine before anything is loaded.
3. **Try the snapshot file**, if configured and present. Its header (graph id, lineage, counter and
   sequence positions) is read first, on its own, and checked against PostgreSQL's current lineage
   and against where PostgreSQL stood when this process started ([§13.5](#135-the-lineage),
   [§13.6](#136-rows-inserted-behind-the-counter)). A file those rule out is refused without reading
   the rest, which can run to gigabytes; that is the ordinary outcome of the first boot after
   `bloodtrail install` or `bloodtrail rollback` ended the lineage. If the counter cannot be read at
   this point, that is no verdict: the check is made again below. A file whose size and node
   count alone prove that its replica will not fit the memory limit is refused here too
   (`SnapshotFileFloor`). Only then is the whole file read and verified.
4. **Otherwise, or if the file is rejected, load from PostgreSQL** (`snapshot rebuilt`,
   `trigger=startup`).

Step 3 has a difficulty: BloodHound **writes to its graph on every startup**. It queues a full
analysis immediately and runs its data pipeline with no delay, so writes begin within milliseconds,
while a large file takes seconds to read. A rule of "use the file only if PostgreSQL's counter
equals its stamp" would almost never succeed. Instead:

- **Buffering.** While no replica exists, each write's apply records its counter number and the keys
  it touched in a **boot buffer** ([`bootgap.go`](internal/engine/bootgap.go)); a write that turned
  out to have no effect records its number alone. The buffer holds up to 4,096 writes and 262,144
  keys; the write cap is about 2.3 times the most measured in a deliberately adversarial benchmark
  of tiny, rapid writes (1,765 buffered during one startup). Overflowing, or a write that cannot be
  replayed (a fallback-shaped write, or one that recorded changes without a counter), makes the file
  unusable for this startup.
- **A frozen target.** Once the file has been read, the attempt reads PostgreSQL's counter **P** and
  its lineage once, in one statement. A file from another lineage, one stamped ahead of the counter
  recorded when this process started or behind it, or one with rows inserted behind the counter, is
  refused at once (`fileRefusal`): no write this boot could observe would make it right, so there is
  nothing to wait for. The same questions are asked of the file's header before the file is read, so
  such a file usually costs no read either. A file that names another graph than the default one is
  refused in both places too (`refuseOtherGraphsFile`): every graph of a database shares the one
  counter and lineage, so nothing else would tell a renamed or copied file apart.
- **The kind table.** Next, the attempt reads PostgreSQL's whole `kind` table and merges it into
  the file's (`mergeFileKinds`, `KindTable.MergeNames`). PostgreSQL's kind table can gain rows with
  no graph write: BloodHound v9.10's startup SQL inserts `ADCSESC16` and
  `CoerceAndRelayNTLMToADCSRPC` directly, so the counter does not move and a file saved by v9.9
  still matches it. Without the merge the view could not resolve those names, and a query naming
  one would decline. The merge only adds rows. The file is refused instead if a kind id it holds
  names another kind in PostgreSQL, if a name it holds sits under another id there, or if it names
  a kind PostgreSQL no longer holds: its rows' kind ids would no longer mean what they meant (DAWGS
  never changes a kind row, but BloodHound does, [§5.3](#53-the-wrapper)). What survives is exactly
  PostgreSQL's table as read, and the next save writes it, in the same format. The read is one
  statement on the same pool as the counter read, made before `applyMu` is taken; it holds no other
  lock while it waits, so it cannot deadlock with DAWGS's schema statements, and it holds its
  connection for that statement only.
- **Coverage.** With the file stamped **N**, the buffered numbers up to P, sorted, must be exactly
  N+1, N+2, …, P, each once. A gap means a write this process has not seen finish: one of its own
  still in flight, or one of another server. Numbers above P are ignored; those writes reach the
  replica through the ordinary path whichever way the race goes.
- **Settle-wait.** A write claims its number when it starts but reaches the buffer only when it
  finishes, so a busy startup always has a few numbers in flight. While the only problem is a gap,
  the check is repeated every 50 ms for up to 5 s (a large batch chunk was measured at 1.5–2 s
  between its bump and its apply). Numbers that contradict the file itself reject it at once,
  since no later write can take a number away: a number buffered twice, a buffered number at or
  below the file's stamp (this boot drew a number the file already claims, so PostgreSQL went back
  since the file was written), or a frozen counter below the stamp (`bootGapCoveredAt` reports
  them as a contradiction, not a gap).
- **Replay.** Once covered, the buffered writes are replayed onto the file's replica in number
  order, using the same read-back and segment-building code as ordinary write-through, and the
  result is warmed, as every view write-through publishes is, and published as one view
  (`snapshot file loaded`, with a `replayed_writes` count). Number
  order is the order in which the writes *started*, not the order in which they committed, and it
  does not matter: read-back always returns PostgreSQL's *current* state for each key, and a
  kind-scoped delete is read back too, through the candidates the view being replayed onto holds
  ([§12.1](#121-record-the-keys-then-read-back-the-truth)); a replayed write whose read-back
  records the one fallback read-back can record ([§12.3](#123-reading-back)) rejects the file
  instead, like every other doubt below, since the view would otherwise be published missing a
  row. (When
  kind-scoped deletes were replayed as instructions, a delete that started first but committed last
  could erase a row written in between.) Publishing the result also raises the watermark ledger to P
  ([§13.1](#131-the-counter)).

Any doubt rejects the file (`snapshot file rejected`, with a `reason`, or an `error` for an
unreadable file) and falls through to a normal load: a corrupt or wrong-version file (every file
from before version 3 among them), a file from another watermark lineage
(`watermark lineage changed since the file was written`), any file at all when the start state
could not be read (`where PostgreSQL stood when this process started could not be read`), a file
stamped ahead of the counter recorded at start
(`the watermark counter was behind the file's stamp when this process started`) or behind it
(`writes were counted after the file was written and before this process started`), a file of
another graph (`the file holds another graph than the default one`), a
file whose id sequences moved while the counter did not
(`rows were inserted since the file was written by a writer that did not advance the watermark`),
buffered numbers that contradict the file (`boot write buffer contradicts the file: …`, naming which
contradiction), a kind table that disagrees with PostgreSQL's
(`kind table disagrees with PostgreSQL's`, with the clash as `error`, or
`the file names kinds PostgreSQL's kind table no longer holds`) or could not be read
(`read pg kind table failed`), a replica adopted by another path meanwhile, the memory limit, a
failed counter read, a gap still open after 5 s (`boot gap not covered by buffered writes`), an
unusable buffer, the engine entering FALLBACK or a watermark failure settling during the load, a
replay error, or a replay whose read-back could not express a write as a delta
(`boot write replay cannot be expressed as a delta: …`, naming the reason).
Rejecting is always safe, just slower. Because `bloodtrail install` ends the lineage before
BloodTrail can start, the first boot after every install rebuilds from PostgreSQL.

A panic anywhere in the attempt (reading the file, replaying the buffer, warming or publishing the
view) does not end the process (`bootFromSnapshotFile`): it is logged as
`bloodtrail: snapshot file boot panicked` at Error with the stack, the engine enters FALLBACK, the
file is deleted (`snapshot file invalidated`), and the boot falls through to a normal load, whose
adoption ends the FALLBACK. Without the delete, a panic that depends on the file would recur at
every start.

In `bench/applybench`'s boot test at about five million nodes, which reopens the driver while a
writer keeps writing, all three restarts used the file, replaying 844, 1,765 and 943 buffered
writes, with a median startup of 10.2 s (the slowest, with 1,765 replays, took 19.2 s). Before the
settle-wait was added, the same scenario had rejected the file three times out of three.

**Code.** [`compact.go`](internal/engine/compact.go): `maxSegments`, `DefaultCompactEntries`,
`DefaultCompactBytes`, `collapseSegmentStackIfNeeded`, `maybeStartCompaction`, `runCompaction`,
`foldAndAdoptCompaction`, `foldFailed`, `adoptCompaction`.
[`persist.go`](internal/engine/persist.go): `SaveSnapshot`, `saveSnapshotAfterCompaction`,
`saveSnapshotProbe`, `reasonUnresolvedWatermark`,
`saveSnapshotPrepare`, `saveSnapshotWrite`, `invalidateSnapshotFile`, `removeSnapshotFile`.
[`file.go`](internal/engine/snapshot/file.go) and
[`validate.go`](internal/engine/snapshot/validate.go): `WriteSnapshotFile`, `RemoveSnapshotFile`,
`syncDir`, `ReadSnapshotFile`, `ReadSnapshotFileHeader`, `Stamp`, `Header`,
`validateSnapshotStructure`, `validatePropStore`.
[`snapshot.go`](internal/engine/snapshot/snapshot.go): `Lineage`, `WatermarkLineage`.
[`boot.go`](internal/engine/boot.go): `Start`, `Stop`, `runBootLoad`, `loadRetryDelayAfter`,
`tryLoadSnapshotFile`, `adoptSnapshotFileView`, `mergeFileKinds`, `adoptSnapshotFileAttempt`.
[`kinds.go`](internal/engine/snapshot/kinds.go): `KindTable.MergeNames`.
[`load.go`](internal/engine/load.go): `queryKindTable`.
[`bootgap.go`](internal/engine/bootgap.go): `bootGapBuffer`, `bootGapCoveredAt`, `bootGapVerdict`.

---

## 15. Memory

Memory is the price of the approach. This section gives the cost per element, what the engine's own
estimate covers, and how to size a container.

### 15.1 Cost per element

`Snapshot.ApproxBytes` ([`snapshot.go`](internal/engine/snapshot/snapshot.go)) estimates the base's
size from fixed per-element sizes:

| Item | Bytes | Made of |
|---|---|---|
| Each edge | 28 | Targets 4 + 4 and kinds 2 + 2 for the forward and reverse CSR (12 bytes: the bare path-search topology), plus the database edge id 8, the reverse-to-forward pointer 4 and the edge-id permutation 4 (16 bytes: what builder serving needs) |
| Each node | 52 | Database id 8, forward and reverse offsets 8 + 8, kind offset 4, and an estimated 24 for its entry in the id map |
| Each kind label on a node | 2 | `NodeKinds` |
| Each distinct node kind | 120, plus N/8 or 12 to 20 per node carrying it | A map entry and the set's own fields, plus one full-width bitset, or for a kind at most one node in 128 carries, a member list (4) and a hash table (8 to 16) |
| Each property value | 24 + its bytes | One `propEntry`, plus its text or JSON in the arena |
| Each node's property list | 4 | Its offset |
| Each objectid index entry | 24 | The key shares the arena's bytes |

For a graph with one kind per node, that is 28 bytes per edge and about 54 per node for the
topology. On the 4.76-million-node, 48.9-million-edge synthetic AD graph from `bench/adgen`, with
realistic property bags, the whole estimate came to about **3.76 GiB**.

### 15.2 What the estimate leaves out

`ApproxBytes` is computed from fixed constants and array lengths, not measured. For a base it does
not include the eagerly built edge-kind index, its memo of relationship-kind unions
([§6.3](#63-read-indexes-that-postgresql-does-not-have); it also holds every view's merged copies,
and is bounded at eight unions of 4 bytes per node with a 64 MiB floor, about 145 MiB at 4.76
million nodes), the lazily built property indexes and value-shape memos, or Go's own heap overhead.
Of the property indexes, the string index takes up to 12 bytes per text value of each property
queried (three lists of node ids), and the value indexes of one base together at most 64 bytes per
node with a 64 MiB floor, about 291 MiB at 4.76 million nodes
([§6.3](#63-read-indexes-that-postgresql-does-not-have)).
For a view with segments (`View.ApproxBytes`) it adds each segment, with the earlier segments a
merged one still refers to ([§6.4](#64-segments-the-write-through-deltas)), and then every helper
structure `View.Warm` builds, building them first if nothing has: the merged segment and the virtual
ids, the dead, overridden, touched-edge, dirty and delta-adjacency bitsets, the delta adjacency, and
the merged adjacency of the touched nodes, plus the merged kind table and any merged kind bitsets
queries have built. Several of these are sized by the base rather than the delta, a bit per node
(per base edge for the touched-edge set) for each bitset and 4 bytes per node for each side of the
merged adjacency, so on the 4.76-million-node graph a view with even a one-edge delta is estimated
about 40 MB above its base. The estimate once left those out, charging 36 bytes for a one-edge delta
whose helpers held 8.7 MB on a million nodes. The delta's own property postings and edge-kind index,
built per query, are still not counted. It is the figure `BLOODTRAIL_MEMORY_LIMIT` is compared
against: for a full load and a snapshot file, the new base and room for the smallest write there is
(`MinOverlayBytes`); for each applied write, the warmed view. That room is about 8 bytes per node,
the two row arrays every view with a delta carries, and a base that does not leave it is refused,
since no write could be applied to it. A file that is certain to need more, by its size, is refused
before it is read. An ordinary write needs more than the smallest: a few bits per node and per base
edge for the bitsets, and the delta itself. A limit that leaves too little for that is passed again
and again, at the cost of one load per 10 minutes ([§12.5](#125-fallback)). The room the delta
needs: with user-sized nodes, about 40 MiB for a bulk ingest at the entries bound, 60 MiB for 12,000
writes of one node and one edge each, and up to `BLOODTRAIL_COMPACT_BYTES` for uploads that keep
rewriting the same nodes. A segment's estimate is held to within a factor of 1.6 of the heap it was
measured to use, either way, by a test. Adopting a compaction and merging the segment stack are not
checked against the limit. An applied write is compared only after its segment is built, which takes
several times the memory the segment ends up holding, so the one write that can be arbitrarily
large, a kind-scoped delete, is capped before anything is built: past the staging bound it is a
fallback, whatever the limit ([§12.1](#121-record-the-keys-then-read-back-the-truth)).

So the limit bounds the estimated size of the replica the engine keeps, not the memory of the
process. A load needs more while it runs: the rows it has staged, the arrays it builds from them and
the replica it is about to replace are all in memory together. With 300,000 nodes and as many edges,
estimated at 62 MiB, the heap peaked at about 130 MiB during a first load and at about 260 MiB
during a second one that replaced its replica, garbage not yet collected included.

### 15.3 Sizing a container

What an operator actually sees is the memory of the container. In the end-to-end benchmark (about one
million nodes and 2.4 million edges, `GOMEMLIMIT=2800MiB`), the BloodHound container with BloodTrail
used **2.5–2.7 GiB** once the graph was loaded and 3.2 GiB at its peak, against 0.9–1.0 GiB and
2.3 GiB for stock BloodHound. PostgreSQL, in a container of its own, used a little less with
BloodTrail (0.5–0.6 GiB against 0.6–0.7 GiB).

Go's garbage collector, left alone, lets the heap grow to about twice the live data before
collecting. The README therefore recommends setting `GOMEMLIMIT` on the BloodHound container. On the
benchmark graph, an earlier release took 3.9 GiB without it. A reasonable value is about three times
the size BloodTrail logs (as `bytes`) on its `snapshot rebuilt` line, since the derived indexes and
each query's working set live alongside the replica. The indexes alone are a small part of that: on
100,000 users with realistic property bags, one equality query on each of their 27 properties took
the heap from 97 to 116 MiB. On a graph of only a few tens of megabytes, allow for the value
indexes' 64 MiB on top ([§15.2](#152-what-the-estimate-leaves-out)). `GOMEMLIMIT` is a soft limit;
raising `GOGC` instead does the opposite of what is wanted (`GOGC=400` got the container killed for
lack of memory).

Within a single Cypher query, the live-row budget ([§11.9](#119-budgets)) is what bounds working
memory: 2,000,000 rows, and 1.9 GiB of rows and everything kept with them, whatever the query's
text. 2,000,000 rows of a one- or two-step pattern without long trails take 0.3 to 0.9 GiB of that.
The bound is on what a query holds; what it has let go of and the collector has not yet freed comes
on top. Queries that run at the same time each have a budget of their own.

---

## 16. Correctness strategy

"Decline when in doubt" protects correctness only if what BloodTrail *does* answer is right. The
project checks that in four layers.

### 16.1 Unit tests

About 1,490 unit tests in 237 files cover every component on its own: the data structures (including
randomized tests that compare the overlay fast paths with a slow, obviously correct walk, edge by
edge, and folded bases with the layered views they came from), the search engine (bidirectional
search checked against brute force, the depth ceiling, buffer reuse), the recognizers, the
interpreter (plan shapes, value semantics, every parity refusal), the installer's reading of Compose
projects and `.env` files against Compose's own rules, the snapshot file's header and version, and
every observer and apply branch. CI runs them with Go's race detector.

### 16.2 Differential tests against PostgreSQL

The integration suite (421 tests in 149 files, behind the `integration` build tag) runs against a
disposable PostgreSQL. Its central technique is **differential testing**: ask BloodTrail and the
plain PostgreSQL driver the same question on the same database, and compare the answers. The suites
in [`integration/`](integration) open BloodTrail exactly as BloodHound does,
`dawgs.Open(ctx, "bloodtrail", cfg)`; the suites under `internal/engine` construct the engine
directly; the one under `internal/dbswitch` runs the installer's own `psql` statements against the
test database, and the one under `internal/graphtest` smoke-tests the fixture graph the pre-built
corpus runs on.

| Suite | What it covers |
|---|---|
| DAWGS corpus | The conformance cases of the DAWGS version the test is built against (375 in v0.8.0 to v0.9.3, 405 in v1.0.x, including v1.0's cases whose parameters name fixture nodes), against their expected results; a minimum number must be served. A write case that carries post-state checks (two in v1.0.x) also checks, inside its rolled-back transaction, the exact nodes and relationships the write left behind |
| Pre-built corpus | All 228 active entries (153 distinct queries) of BloodHound's pre-built and selector lists, on a deterministic BloodHound-shaped graph. Node ids, edge ids and values must match PostgreSQL, and **every query must be answered by BloodTrail** (the list of allowed declines is empty). Four queries whose tied shortest paths are legitimately ambiguous are compared by node set only. The 22 `shortestPath` queries are then compared once more through strategy D of [§9.3](#93-the-search-strategies), which the fixture is too small to reach unaided (a test-only budget override sends them there); exactly 14 of them, those with two or more nodes on each side, must name strategy D on their served line. The whole set is then repeated after a round of writes applied through write-through, with no reload allowed, strategy D's pass included |
| Random Cypher | 200 randomly generated queries over a small graph full of awkward values: missing vs `null`, special characters, JSON-looking text, negative numbers, lists. Answers must match, or both sides must fail with the same error; every fifth query is followed by a random write |
| Aggregates and text semantics | Added with v0.1.2: `RETURN` aggregates compared row for row **including Go value types**; and 20 text predicates over mixed-type values (numbers and lists where text is expected), each of which must either decline or match PostgreSQL exactly, with "PostgreSQL fails but BloodTrail answered" counted as a failure. Column names are compared by a separate keys-parity suite |
| Parity fixes | Differential tests added after v0.1.2, each over data chosen to expose one class of difference found then: `=`/`<>` operand pairings, `WITH` constants and the `LIKE` operators; typed comparisons (`coalesce` without a literal, property casts, returned number columns); a `LIMIT` passed into a walk or a shortest-path search, whose answer must have exactly as many rows as PostgreSQL's; the regular-expression anchor over an overlay; the `allShortestPaths` shapes of [§9.3](#93-the-search-strategies); and strategy D on the three pre-built texts it exists for, under a `LIMIT` at every level boundary, on a graph with unique shortest paths (compared path for path) and one full of ties, where under DAWGS v0.x the engine must also return PostgreSQL's count of pairs at every depth, and under v1.0 stock PostgreSQL refuses the query on a low traversal budget; on a text with a property condition on both ends, which v0.x searches pair by pair, under the `LIMIT` contract only (in both, every run through strategy D must name it on its served line, and every reference run strategy B); and on 80 random `shortestPath` texts over random graphs with self-loops and parallel edges, each run under five `LIMIT` settings, no `LIMIT` among them, under the `LIMIT` contract, where every served line must name a strategy and at least 80% of them strategy D, since a side with a single node goes to strategy A or B. Shapes that must be answered from memory are marked so; any other may decline, but whatever the engine serves must match PostgreSQL, and serving a query PostgreSQL rejects fails the test |
| Later parity fixes | One differential per class of difference a later review of the whole codebase found, each written to fail before its fix: number semantics (integer widths and overflow, float literals, the cast a property gets from its partner, float underflow, integers beyond 2⁵³ and non-canonical spellings), the regular-expression dialect, `IN` lists with non-literal elements, `split` with a `null` separator, node variables compared with scalars, `ORDER BY` name resolution, `OPTIONAL MATCH` shapes, re-mentioned nodes, pattern predicates (by clause, and over self-loops), parenthesised `LIKE` anchors, zero-length paths and zero upper bounds, shortest-path endpoint and binding rules, named branching chains under `LIMIT`, text and object-valued columns, the shapes DAWGS translates into SQL that says something else ([§11.10](#1110-the-translate-gate)), and cancelled requests; plus one catalogue check that reads the server's reserved key words and fails if the `ORDER BY` name guard (`pgReservedWords`) lacks any of them |
| Edge kinds PostgreSQL does not know | Some thirty queries naming one, in every place a pattern can: under v1.0 each must be served and match PostgreSQL, under v0.x each must decline and PostgreSQL must fail it; shortest paths over nothing but such kinds must decline; the same for builder counts, id fetches and all-shortest-paths reads; and a kind registered after the view was built must decline as `unknown_kind`, then be served once the replica holds it ([§11.11](#1111-edge-kinds-postgresql-does-not-know)) |
| Random conditions over no rows | 2,000 generated conditions that mix operand types freely, over an empty graph. No row reaches them, so an error from PostgreSQL is one it raises whatever the data holds, and the engine must have declined the query |
| Random paths | 200 shortest-path questions on random graphs with self-loops and parallel edges |
| Builder matrix | Every builder shape BloodTrail recognizes, on hand-made and random graphs |
| Write-through | 15 classes of write (upserts, cascading deletes, deletes by kind, partially failed batches, concurrent writers, a "delete sourceless data" whose exclusions name a kind PostgreSQL registered but no row carries, …). After each recognized write, the very next read must be answered by BloodTrail and match PostgreSQL (for five classes, whole rows including full property bags; for the rest, the values and counts the write changed), and no reload may have happened; one class deliberately forces a fallback and checks the recovery, and one stresses concurrent writers |
| OpenGraph | BloodHound v9.6.0's OpenGraph calls, unchanged through v9.7.1, replayed through the real driver: uploads with and without a source kind, with kind registration and `RefreshKinds` inside the open batch; objectid-keyed upserts of text, number, boolean and text-list values, multi-kind and stub nodes, and an edge from an AD user, which gains the source kind; endpoints resolved by name and by property, one to nothing; a failed upload that registers its source kind and writes no row; Cypher reads, builder counts and pathfinding over an extension's traversable kinds; deletes by edge kind, of sourceless data and of a source kind. After every step, answers must equal the plain PostgreSQL driver's and be served from memory, with no fallback and no rebuild. Two kinds of read go to PostgreSQL by design and are only compared: the endpoint lookups by name or property, and one Cypher query that names a kind no row carries |
| Write path under load | Kind-scoped deletes racing writers that create rows of the same kind (in an open transaction, and four writers at once), an objectid re-keyed under a write keyed by the old one (for an endpoint the replica holds; for one it has never seen, where the edge is found by its other endpoint and staged without a reload, inside a cleanly committed write and inside a batch that committed it and then failed alike; and for one where BOTH endpoints are re-keyed, which has no endpoint to query on and falls back instead of dropping the edge -- and does not fall back when the write itself failed), both sides of the fan-out cap that bounds that lookup, and the two failed-batch shapes that say why no narrowing available to read-back is worth its cost ([§12.3](#123-reading-back)); writers on a saturated connection pool (with and without the engine, and a read-back that has to resolve a kind no cache has seen), failed and panicking batches and transactions, updating clauses in a query's final criteria, `AND`ed kind matchers in a relationship delete, builder and path serving on a database with two populated graphs, kind id 32,767, a compaction that captures an edge before its endpoint, and a row deleted by a batch that is still open and created again through every write path |
| Writes that commit late | Every kind of write call with its connection cut while the server is held at the `COMMIT`: the commit that follows must reach the replica, and for a batch's keyed writes without a reload. The write fence itself: what it waits for and what it does not, one that gives up (no serving, no load, no snapshot file until the write has ended, then the row), a shutdown during and after the wait, a statement a previous process left running, and none of it for an ordinary write ([§12.6](#126-a-failed-write-postgresql-is-still-running)) |
| Watermark and startup | The counter moves once per write scope, checked for single calls and for a batch nested in a transaction (once each); the snapshot file loads under BloodHound's real startup order; shutdown saves despite an already-cancelled context, with the write path's pool still open -- also with an `Apply` parked mid-read-back by a table lock when the shutdown begins, whose remaining queries then run on that pool, so its write is replayed instead of costing a fallback, what the engine serves still matches PostgreSQL, and the save still writes its file; and the pool outlives no test that created one, which is what keeps an engine nobody closes from leaking it; a save racing a failed bump removes its own file; a file whose boot panics is deleted and the boot rebuilds. A file saved before kinds were inserted straight into the kind table, as BloodHound v9.10's startup does, is still adopted, names them, and serves a query filtering on one with the answer PostgreSQL and a fresh rebuild give, also once an edge of one is written after the boot or replayed by it, with its kind named from the view; one whose kind ids disagree with PostgreSQL's (a renamed kind, a kind moved to another id, a deleted kind) is refused. The lineage: a file saved before the stock image wrote the graph (the rollback-and-reinstall cycle), before `--replace-postgres-graph` replaced it, or from another lineage with a matching counter is refused on its lineage, also while boot writes are buffered, and on its header alone; a file names the lineage its replica was loaded in; once the column exists, a start does not wait on a reader of the table, and the one start that must add it, finding the table held, gives up after the lock timeout and leaves the column to a later start. The id-sequence check: rows inserted through the plain PostgreSQL driver after the save cost the file its adoption, BloodTrail's own boot-time inserts do not. The installer's lineage statement runs against every shape the table can have, and the `--replace-postgres-graph` truncate ends the lineage. Convergence: a save is refused while an earlier bump's response is still in flight (held back by a proxy after PostgreSQL committed it), and while a second engine's counter is unaccounted for, until a rebuild has loaded its write; a file stamped ahead of the counter at start is refused, and buffered boot writes that contradict the file reject it at once |

Every comparison is paired with **served-answer evidence**: the tests count BloodTrail's "served"
log lines per call, to tell "BloodTrail answered, correctly" apart from "BloodTrail declined, and
PostgreSQL answered correctly". Most suites also set minimum counts of served and non-empty answers,
so that a change which quietly makes BloodTrail decline *everything* (always correct, and therefore
invisible to a plain comparison) fails them.

Both suites run against every DAWGS version a supported release resolves to
([§18.2](#182-supported-versions-and-ci)), and the PostgreSQL side of each differential runs that
same version. Under DAWGS v1.0 each differential built on `graphtest.OpenPG` runs it with the
traversal budget lifted (`OpenPG` sets both settings on every connection), so PostgreSQL is the
reference for the query rather than for its budget. One test
(`TestEngineAnswersWherePostgreSQLExceedsItsBudget`) sets a low budget instead and
checks both halves: stock PostgreSQL refuses a `shortestPath` with SQLSTATE `54000`, and BloodTrail,
on the same connections, answers with paths that match PostgreSQL's with the budget lifted, endpoint
for endpoint and hop for hop ([Section 19](#19-limitations)).

### 16.3 The blind spot, and the end-to-end test

A differential test only compares the queries BloodTrail *chooses* to answer, and only in the terms
it compares. Two episodes show the limits:

- A bug that made BloodTrail answer `MATCH (t:Group) WHERE t.objectid ENDS WITH '-512'` with **zero
  rows** ([§6.6](#66-two-lessons-written-into-the-view)) passed the unit tests, the race detector,
  200 random differentials and the pre-built differential. Only the end-to-end test caught it,
  because BloodHound turns an empty Cypher result into an HTTP 404.
- The test graphs held text wherever text was expected, and the comparisons ignored Go value types,
  so wrong answers involving numbers stored as text, and integer-versus-float count columns, went
  unnoticed until v0.1.2 added mixed-type fixtures and a type-aware aggregate comparison.

The **end-to-end test** ([`build/e2e.sh`](build/e2e.sh), run in CI on every change against
BloodHound v9.6.0 and against the newest supported release) builds the real image, starts
BloodHound's own example Compose setup on Neo4j,
installs BloodTrail with the installer (migration included), uploads a small fictional domain, lets
analysis run, and then checks, through BloodHound's HTTP API and the container logs, that:

1. install, ingest and analysis together caused **exactly one** full load (the startup one) and at
   least one write-through apply, so every write was followed without a reload;
2. a node that only *analysis* creates can be found by a Cypher query, still without a reload;
3. pathfinding, a group-member listing, and two pre-built queries (including the `ENDS WITH '-512'`
   one) return non-empty answers **served by BloodTrail**;
4. **OpenGraph** ([`build/e2e-opengraph.sh`](build/e2e-opengraph.sh), with the files in
   `testdata/opengraph`): an extension schema is registered and three OpenGraph files are uploaded
   through BloodHound's own upload API: nodes and id-matched edges with a source kind, including a
   stub endpoint and an edge from a user of the fictional domain; edges matched by name and by
   property, one of which resolves to nothing, so the job must end partially complete with exactly
   one warning, about that edge; and a file that fails validation after registering its own source
   kind. Fourteen Cypher queries and three pathfinding calls follow (the last must find nothing,
   since only a non-traversable edge joins its two nodes), then clearing sourceless data and then
   the source kind. A graph answer is compared by content: the sorted objectIds of its nodes and the
   sorted (source, target, kind) triples of its edges, not just their number. The expected answers
   are derived from the fixtures and pinned in the script; their sizes are what stock BloodHound
   v9.6.0 returns on PostgreSQL, with one exception: the whole-graph count after the sourceless
   delete, a pinned 131, came from BloodTrail's own answer in an earlier CI run (it agrees with the
   fixture's node counts, a cross-check rather than a measurement on stock PostgreSQL, and holds for
   the ingest and analysis of v9.10.1 and v9.11.2 too). Every checked answer must carry its `cypher
   engine served` or `path engine served` marker, and the phase must log no `snapshot rebuilt` and
   no `fallback entered`. The one `allShortestPaths` query whose answer differs between DAWGS v0.x
   (the overall shortest paths) and v1.0 (each reachable user's own shortest path, per pair) is
   expected per the DAWGS version the release under test resolves, and a version the test does not
   list fails it. With `CHECK_SERVED=0` the script checks the same expectations against BloodHound
   on the PostgreSQL driver;
5. a restart with a snapshot directory saves the file on shutdown and then either uses it (no
   reload, matching stamp) or rejects it for one of two legitimate reasons: a counter gap the
   buffered writes could not cover, with PostgreSQL ahead of the file, or a fallback-shaped write
   during the boot. Any other rejection, a changed lineage or rows inserted behind the watermark
   included, fails the test, and a pathfinding request after the restart must be answered by the
   path engine;
6. rollback, a refused second install (and the rollback that clears the backup and manifest it
   left), a reinstall with `--replace-postgres-graph`, and a final rollback all behave as
   documented.

### 16.4 Ground rules

[`CONTRIBUTING.md`](CONTRIBUTING.md) sums up the discipline: a change that lets the engine answer
more needs differential evidence against the live PostgreSQL oracle, not an argument; every
behaviour change lands with a test that fails without it; and every enforced benchmark threshold is
derived from a measurement and pinned by a test.

---

## 17. Performance

### 17.1 End to end

[`BENCHMARK.md`](BENCHMARK.md) compares complete BloodHound CE installations, stock with PostgreSQL and
with BloodTrail v0.5.0, on the same graph and the same machine, for BloodHound v9.7.0 and v9.11.2. It
also holds a separate, smaller comparison on OpenGraph data ([§17.5](#175-opengraph)).

| | |
|---|---|
| Host | Apple M3 Pro laptop; Docker VM with 12 CPUs and 7.65 GiB; all images native `linux/arm64` |
| Graph | 996,594 nodes and 2,377,108 edges on v9.11.2 (996,587 and 2,435,479 on v9.7.0, from the same files), generated by `bench/shgen` and loaded through BloodHound's normal upload: 450,008 users, 220,000 computers, 22,057 groups, 4 domains, 60,000 Entra users, 20,000 Entra devices, 3,000 Entra groups, 601 applications, 20 roles |
| Queries | every pre-built and selector query, plus 34 adversarial queries written to find BloodTrail's weak spots: v9.11.2's own pre-built queries on v9.11.2, v9.6.0's on v9.7.0 |
| Method | One discarded warm-up, then the median of three runs, 0.25 s apart; the whole set twice |

| First pass | v9.7.0 stock | v9.7.0 BloodTrail | v9.11.2 stock | v9.11.2 BloodTrail |
|---|---:|---:|---:|---:|
| Total of the queries both answer (182 and 183) | 89.8 s | **6.7 s** (13.4× faster) | 170.3 s | **6.2 s** (27.7× faster) |
| Median query | 38.0 ms | 17.2 ms | 35.4 ms | 17.3 ms |
| Faster / slower / equal | — | 142 / 33 / 7 | — | 156 / 26 / 1 |
| Best case | — | 985× faster | — | 1,377× faster |
| Worst case | — | 1.9× slower | — | 1.8× slower |
| BloodHound container, median after loading | 0.93 GiB | 2.47 GiB | 1.00 GiB | 2.67 GiB |
| Loading the graph, end to end | 273 s | 302 s (+11%) | 282 s | 307 s (+9%) |

The ten queries that cost stock BloodHound v9.11.2 the most:

| Query | Stock | BloodTrail | |
|---|---:|---:|---|
| Shortest paths to Tier Zero / High Value targets (`system_tags`) | 52,734.5 ms | 38.3 ms | 1,377× |
| Shortest paths to Tier Zero / High Value targets (`Tag_Tier_Zero`) | 52,175.8 ms | 38.7 ms | 1,348× |
| Kerberoastable users with most admin privileges | 10,505.5 ms | 370.3 ms | 28.4× |
| ADV2: two variable-length segments in one pattern | 7,780.3 ms | 468.9 ms | 16.6× |
| Shortest paths to Domain Admins | 7,244.2 ms | 84.2 ms | 86.0× |
| ADV2: `allShortestPaths` between kind-only endpoints | 6,555.7 ms | 27.2 ms | 241× |
| Shortest paths to Domain Admins from Kerberoastable users | 5,550.1 ms | 121.5 ms | 45.7× |
| Tier Zero AD principals synchronized with Entra ID (`system_tags`) | 4,456.3 ms | 51.5 ms | 86.5× |
| Domain Admins logons to non-Domain Controllers | 2,367.6 ms | 229.8 ms | 10.3× |
| Shortest paths from Owned objects (`system_tags`) | 1,869.8 ms | 18.7 ms | 100× |

Three more end in an error on stock v9.11.2, when DAWGS's traversal limit stops them after 30 to 61
seconds, and are answered with BloodTrail: "Shortest paths to Azure Subscriptions" (21 ms), "Shortest
paths to systems trusted for unconstrained delegation" (364 ms) and an adversarial `shortestPath`
between two unconstrained kinds (45 ms). They are in none of the totals.

**On Neo4j.** Stock BloodHound v9.11.2 was measured on Neo4j 4.4.42 too, which is what BloodHound's
Compose file uses by default. PostgreSQL and BloodTrail were measured again straight after it, and
each of the three was restarted first:

| | Neo4j | PostgreSQL | BloodTrail |
|---|---:|---:|---:|
| Queries answered within 90 s, of 188 | 182 | 183 | 186 |
| Total of the 179 all three answer | 87.3 s | 49.6 s | **5.4 s** |
| Of which 10 shortest-path searches | 73.2 s | 10.9 s | **0.3 s** |
| Of which 169 other queries | 14.2 s | 38.7 s | **5.1 s** |
| Median of the 179 | 27.8 ms | 34.0 ms | **16.7 ms** |

Five shipped shortest-path queries did not finish on Neo4j within 90 seconds and are not in those
totals. With a 10-minute limit three of them took 145 to 236 seconds, and "Shortest paths to Domain
Admins" and one version of "Shortest paths to Tier Zero / High Value targets" were still running at
the end. BloodTrail answers each of the five in 37 to 353 ms. [Section
2.7](#27-why-path-questions-are-slow-in-the-database) explains why. On the other queries Neo4j and
PostgreSQL are close, apart from four that take PostgreSQL more than two seconds each. Neo4j is
faster than BloodTrail on 6 of the 179, among them the shipped "Domain Admins logons to non-Domain
Controllers" (33 ms against 239 ms).

An earlier set of the PostgreSQL and BloodTrail runs, on a busier machine, gave the same picture
with smaller margins on the small queries: 12.1× and 25.4× in total, 50 slower queries on each
version, and 15–16% more time to load the graph.

### 17.2 Where it is slower, and why

Only 18 queries on v9.7.0 and 10 on v9.11.2 were slower in both passes. One stands out: a `CONTAINS`
search over 450,008 user names on v9.11.2, at 131 ms against 71 ms. Nearly all the others are ones
both installations answer in about 20 ms or less. BloodHound logs the time a query spends in the
graph driver and the time of the whole request, which shows where it goes. For the queries that stock
answers in under 25 ms, the medians are:

| Installation | Queries | Total | Graph driver | Rest of BloodHound | Client and network |
|---|---:|---:|---:|---:|---:|
| v9.7.0 stock | 70 | 16.5 ms | 0.71 ms | 11.2 ms | 4.5 ms |
| v9.7.0 BloodTrail | 70 | 16.6 ms | 0.73 ms | 11.1 ms | 4.6 ms |
| v9.11.2 stock | 81 | 17.5 ms | 1.38 ms | 11.1 ms | 4.6 ms |
| v9.11.2 BloodTrail | 81 | 16.8 ms | 0.74 ms | 11.3 ms | 4.7 ms |

The graph driver takes about a millisecond on either. About 11 ms of every such request is
BloodHound's own Cypher handling (parsing, rewriting, complexity analysis, building the response),
which no driver affects, so which side comes out ahead changes from one pass to the next.

### 17.3 Why the results look the way they do

One comparison explains nearly every row: **BloodTrail's access paths against PostgreSQL's**
([§2.5](#25-the-postgresql-backend)).

- **Multi-step path queries** gain the most (the headline shortest-path queries by one to three
  orders of magnitude), because BloodTrail walks arrays in memory while PostgreSQL runs SQL one ring
  at a time over temporary tables. Path queries whose search is small, or whose time goes elsewhere,
  gain less, and a few tie.
- **Where PostgreSQL had an index BloodTrail lacked, BloodTrail lost**, until it added its own. The
  edge-kind index ([§6.3](#63-read-indexes-that-postgresql-does-not-have)) exists for exactly this
  reason.
- **Where PostgreSQL has no usable index** (most property conditions), both sides would have to
  scan, and scanning in Go over decoded values is not faster than PostgreSQL scanning `jsonb` in C.
  BloodTrail wins there only by using the indexes PostgreSQL *lacks* (text, value and regex anchors,
  [§11.5](#115-turning-conditions-into-index-lookups)), and only if the planner actually chooses
  them.
- **Millisecond queries** tie, because BloodHound's own request handling dominates.

### 17.4 Component benchmarks

On the 4.76-million-node, 48.9-million-edge `bench/adgen` graph (four domains, so *Domain Users* is
a 700,000-member hub), the component benchmarks measure BloodTrail against a loaded PostgreSQL.
`cypherbench` and `builderbench` run the real driver with the plain PostgreSQL driver as the
baseline, `pathbench` drives the engine directly, and `applybench` compares the driver with and
without `BLOODTRAIL_ENGINE=off`:

| Benchmark | Result |
|---|---|
| `bench/pathbench`: random user → computer shortest paths | median 0.02–0.05 ms, 95th percentile 85–104 ms |
| `bench/pathbench`: "shortest paths to Domain Admins" for every Domain Admins group | 0.28–0.49 s |
| `bench/cypherbench`: objectid lookup | 579–1,590× faster than delegating |
| `bench/cypherbench`: pre-built "Shortest paths to Domain Admins" | 42–59× faster (about 0.3 s against 15–17 s), measured with the query's 64-kind alternation, before it tracked v9.10.1's 67 |
| `bench/cypherbench`: pre-built `COLLECT` anti-join | 8.4–14.5 s; PostgreSQL did not finish within its 120 s cap |
| `bench/cypherbench`: `ENDS WITH '-512'` scan, two-flag scan with `LIMIT` | 1.31× and 1.87× on an idle machine (PostgreSQL is fast here too) |
| `bench/builderbench`: count nodes of a kind | about 30,000–44,000× |
| `bench/builderbench`: `FetchDirectedGraph` over `MemberOf` | 1.75–2.66× (limited by the number of rows returned) |
| `bench/applybench`: write-through overhead | 19–34% |
| `bench/applybench`: compaction / file save / file read / startup from file | about 26 s / 27–30 s / 8–9 s / 10–14 s |

### 17.5 OpenGraph

`BENCHMARK.md` also holds a separate, smaller comparison on OpenGraph data (custom node and edge
kinds), not part of the sweep above: what a user of OpenGraph data sees with and without BloodTrail.

| | |
|---|---|
| Hardware | Linux VM, 4 vCPU, 15 GiB RAM; both arms native binaries against one local PostgreSQL 16 |
| BloodHound CE | v9.6.0 built from source with BloodTrail's patch; only `graph_driver` differs (`pg` / `bloodtrail`) |
| Graph | a [`bench/shgen`](bench/shgen) forest (`-users 20000`) and a [`bench/oggen`](bench/oggen) organization (`-users 100000`): 190,001 OpenGraph nodes and 361,098 edges, 10,000 of them hybrid edges from AD users |
| Harness | [`bench/oggen/bench.py`](bench/oggen/bench.py): each arm starts on an empty database, one arm at a time; per query one discarded warm-up then the median of 7; three complete runs, medians across them; datapipe interval 1 s on both arms |

BloodTrail served every query from memory: its logs show no decline, no fallback, and no rebuild
after the boot load. That the two arms returned the identical answer is **not verified**: each
report recorded a digest of an answer's nodes (objectId and kinds), edges (endpoints and kind) and
literals, but nothing compared the two reports, the digest left out properties and covered only the
last repeat of a query, and the reports of these runs are not kept. `bench/shgen/compare.py` now
compares two reports, properties and every repeat included, and fails on any difference; the runs
have to be repeated to establish it.

| Query | Stock (pg driver) | BloodTrail | |
|---|---:|---:|---|
| Hybrid AD user to repository, pathfinding endpoint | 531.8 ms | 7.7 ms | 69.1× faster |
| Hybrid AD user to repository, `shortestPath` | 464.8 ms | 7.0 ms | 66.4× faster |
| User to repository, pathfinding endpoint | 276.0 ms | 6.4 ms | 43.1× faster |
| `shortestPath`, user to repository | 303.6 ms | 7.7 ms | 39.4× faster |
| Nested team membership, `[:sc_MemberOf*1..]` | 286.9 ms | 7.6 ms | 37.8× faster |
| `allShortestPaths`, every user to a repository | 333.7 ms | 9.3 ms | 35.9× faster |
| `allShortestPaths`, three named users to a repository | 251.7 ms | 8.0 ms | 31.5× faster |
| `count(n)` over the source kind | 46.9 ms | 5.8 ms | 8.1× faster |
| User to team to role, fixed two hops | 32.0 ms | 6.9 ms | 4.6× faster |
| Repositories with team admins, `count(DISTINCT r)` | 84.6 ms | 31.8 ms | 2.7× faster |
| Array property filter (`'security' IN n.topics`) | 28.8 ms | 11.9 ms | 2.4× faster |
| `count(r)` over one edge kind | 80.3 ms | 34.5 ms | 2.3× faster |
| Property scan (`visibility`, `stars`) | 23.4 ms | 12.4 ms | 1.9× faster |
| objectid point lookup | 5.7 ms | 6.8 ms | 1.2× slower |

| Write | Stock (pg driver) | BloodTrail | |
|---|---:|---:|---|
| OpenGraph upload, ingest and analysis | 54.5 s | 68.5 s | +26% |
| AD forest upload, ingest and analysis | 27.0 s | 37.7 s | +40% |
| Clear the OpenGraph source kind | 12.3 s | 13.2 s | +7% |
| API process resident memory after load | 164 MB | 435 MB | |

Paths are the win here as on AD data: every path-shaped query, including the pathfinding endpoint
and hybrid AD-to-OpenGraph paths, answers 30–70× faster. Scans and aggregates gain 2–8×; a point
lookup is about a millisecond slower, BloodHound's own request pipeline being most of its cost
([§17.2](#172-where-it-is-slower-and-why)). Ingest pays for write-through, a quarter more on the
OpenGraph upload. The replica lives in the API process; the stock memory figure leaves out
PostgreSQL's own memory, which serves the stock arm's queries. One AD load on each arm took about
50 s longer, all of it in BloodHound's data-quality step, whose count queries neither arm serves
from memory; the medians exclude both.

`bench/oggen` generates a fictitious source-control organization as OpenGraph JSON (users, nested
teams, repositories with admin, write and read roles, membership and role grants) with an extension
schema; with `-ad`, it links a `bench/shgen` forest's AD users to organization users, for hybrid
paths. Its output is deterministic, with seeded paths of known lengths.

### 17.6 Measuring honestly

An earlier revision of the end-to-end benchmark got three things wrong; the pitfalls are recorded in
`BENCHMARK.md` and the benchmark READMEs. One BloodTrail image had been built for the wrong
processor architecture and ran under emulation (a full scan took 775 ms instead of 122 ms native),
so all its numbers were discarded; local builds now target the host's own platform. The two
installations must never run side by side in the same VM, because they compete for memory.
BloodHound analyses the graph after a load and again on every start, so each run waits until
analysis and compaction have gone quiet before measuring. The machine has to be idle too: in a first
set of runs, taken while macOS was indexing files, small queries spent about half as long again in
the graph driver with BloodTrail, which looked like a regression, but a repeat on a quiet machine
did not show it. Every database-backed benchmark tool has hard time limits, after an early run in
which a declined query kept PostgreSQL busy for 17.5 hours.

---

## 18. Deployment

### 18.1 The image

[`build/build-image.sh`](build/build-image.sh) `<upstream-tag>`:

1. shallow-clones BloodHound at the release tag;
2. checks and applies [`patches/bloodhound-driver.patch`](patches/bloodhound-driver.patch);
3. copies the driver package and `internal/engine` (without tests) into `packages/go/bloodtrail`,
   which BloodHound's Dockerfile already includes;
4. stamps the driver version, points BloodHound's `go.mod` at the copied module with `go mod edit`,
   and runs `go mod tidy`. It then prints the DAWGS version the release pins and the one the image
   resolves, and fails unless they are equal or that exact (release, pinned, resolved) triple is
   listed with its reason in `dawgs_shift_reason` (v9.6.0, v0.7.0 to v0.8.0, is the only entry), and
   unless the resolved version is the one BloodTrail's own `go.mod` names or one listed in
   [`versions.txt`](internal/engine/dialect/versions.txt), the versions the suites have been run
   against. An image therefore never silently ships a DAWGS that no suite has run against, as the
   v9.7.1 image once did (v0.8.1). The engine embeds the same file as its dialect table
   ([`dialect.go`](internal/engine/dialect/dialect.go)), so a version the build accepts always has a
   dialect. `--dawgs-only` stops after this check and prints the resolved version;
5. compiles the API server once as a quick check;
6. builds the image with BloodHound's own Dockerfile, for the host's platform in a local build (a
   pushed build defaults to `linux/amd64`; releases build both `linux/amd64` and `linux/arm64`).

Images are published to `ghcr.io/mihhailsokolov/bloodtrail` as `<upstream>-bt<version>` (for example
`v9.7.1-bt0.1.2`), plus a moving `<upstream>` alias, updated by every image build (and, for
supported releases that have none, by a job that runs weekly and when a DAWGS version is newly
listed). A released installer only ever uses its own exact `<upstream>-bt<version>` image; if that
image does not exist it stops before changing anything and names the alias, which `--image` can
select explicitly, or, when there is no alias either, says that the release has no BloodTrail image.

### 18.2 Supported versions and CI

The supported BloodHound versions are every stable release from **v9.6.0** on, derived from
upstream's own release list by [`build/upstream-tags.sh`](build/upstream-tags.sh) (v9.6.0, v9.7.0,
v9.7.1, v9.8.0, v9.9.0, v9.9.1, v9.9.2, v9.10.0, v9.10.1, v9.11.0 and v9.11.2 at the time of
writing). The same list drives:

- the CI patch guard, which checks on every change that the patch still applies to each supported
  release;
- the release workflow, which builds an `<upstream>-bt<version>` image for each supported release
  and verifies that each can be pulled anonymously **before** publishing the installer;
- a workflow that builds the moving alias for any supported release that lacks one, weekly and when a
  DAWGS version is newly listed.

CI also runs the unit and integration suites with the race detector, the linter over all the code
(the integration-tagged test code included), the tests of the benchmark and build scripts, and the
full end-to-end install-and-rollback test, OpenGraph phase included, against the oldest and the
newest supported release whose DAWGS is listed in `versions.txt`
([§16.3](#163-the-blind-spot-and-the-end-to-end-test)). A `dawgs-versions` job resolves every
supported release (`build/dawgs-suites.sh --list`), and a `dawgs` job runs the unit and integration
suites against each listed DAWGS version they resolve to other than the one in `go.mod`, one matrix
leg per version (`build/dawgs-suites.sh --dawgs`).

A BloodHound release that ships a DAWGS version not listed yet still goes through the patch guard,
but is left out of the suites, the end-to-end test and the image builds, with a warning. A daily
workflow, [`vet-dawgs.yml`](.github/workflows/vet-dawgs.yml), vets such a version instead, one
version at a time: it runs the suites and the end-to-end test against it, and compares the SQL it
generates with that of the nearest older listed version for every Cypher query the two repositories
hold (`build/dawgs-diff.sh`, about 7,000 queries), setting apart the ones the engine answers itself.
That comparison is there because the suites cannot see a changed answer to a query they do not hold.
The workflow files the outcome as an issue, keeps the whole comparison as an artifact of the run
and, when everything passed, pushes a branch that lists the version. A person reads the comparison
and merges it, which starts the image builds. Only the release workflow fails outright while a
supported release is waiting, since it promises an image for each. A release whose DAWGS version
cannot be determined, say because the patch no longer applies to it, is not left out: it turns
`ci.yml` red, and fails in the end-to-end and image workflows on a leg of its own, beside those of
the other releases.

The releases between the oldest and the newest otherwise get only the patch guard on each change;
their images are compiled, patch applied, by the release and weekly workflows, and no end-to-end run
covers them. The two workflows that run on pull requests, `ci.yml` and `e2e.yml`, each end in one
aggregate job, `ci-ok` and `e2e-ok`, that fails unless every job before it succeeded, so that a
branch rule can require those two checks by name. Every third-party action the workflows use is
pinned to a full commit SHA, and goreleaser to an exact version, since a tag runs whatever it points
to when the job runs, with that job's token. The release workflow stamps its images with the tag it
was triggered by (image.yml's `driver_version` input, which a hand-run rebuild of a release's images
can set too), not with what `git describe` makes of the commit, which names a release candidate's
annotated tag when one sits on the same commit. `build/test-workflows.sh` (`make
test-build-scripts`) checks the pins and runs the workflows' key shell steps against stand-ins.

### 18.3 The installer

```bash
curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | sh -s -- install
```

The bootstrap script downloads the `bloodtrail` CLI for the platform (each download is time-limited:
15 s to connect, 600 s in all for the archive and 60 s for `checksums.txt`, so a stalled connection
ends with a message instead of a hang), verifies its SHA-256 checksum itself (it takes the one line
of `checksums.txt` for the archive, requires a 64-digit hash there, and compares it with the
download's; no line, several lines, or a malformed hash stop it, since the `sha256sum -c` that
recent macOS ships accepts input it cannot use), and runs `bloodtrail install` from a temporary
directory under `TMPDIR`, which it removes when it ends, also on an interrupt, a `SIGTERM` or a
`SIGHUP` ([`internal/installer`](internal/installer)):

1. **Inventory.** Stop at once if `COMPOSE_FILE` is set in the shell's environment, even empty, or
   `COMPOSE_PATH_SEPARATOR` is set there to anything other than `:` or nothing: Compose takes both
   over `.env`, so the operator's own `docker compose up -d` from that shell would not load the
   override the install adds there. The same goes for a non-empty `COMPOSE_ENV_FILES` (Compose then
   reads those files instead of `.env`) and a `COMPOSE_DISABLE_ENV_FILE` that Compose reads as true
   (a value it cannot read as a boolean stops Compose itself, and the install too). Work out which
   files make up the Compose project, strictly (see "Reading the project the way Compose does"
   below), and, if the install will have to change `.env`, check that this user can replace it.
   Read the project (`docker compose config`, whose doubled `$` signs `ConfigJSON` undoes),
   requiring the `bloodhound` and `app-db` services. Determine the active graph driver the way
   BloodHound does (`resolveDriver`): a `database_switch` row, else `bhe_graph_driver` in the
   service's environment, in any case, else `graph_driver` in a configuration file put at
   `/bloodhound.config.json` by a bind mount, a Compose `configs` entry or a `secrets` entry
   (`Config.FileAt`), else `neo4j`. Two spellings of the variable that disagree, a file there that
   cannot be read, or a `command` or `entrypoint` of the service's own, which can name another file,
   stop the install rather than pass for `neo4j`. Reach the database as the `postgres` image sets it
   up (`POSTGRES_USER`, else `postgres`; `POSTGRES_DB`, else the user), and take the graph size and
   the host memory. A database with no `database_switch` table is one BloodHound has never started
   on, and stops the install (`dbswitch.Store.Lookup` tells the missing table from a missing row).
   So does a BloodHound whose connection settings certainly name another host or database than the
   project's `app-db` and, on Neo4j, `graph-db` services (`checkConnections`, in
   [`connection.go`](internal/installer/connection.go)), since those are what the install backs up,
   migrates and switches: the settings are read as a URL, as keyword pairs or in parts, a host
   counts as the service's under its service, container and host name, its network aliases and its
   links, and settings that leave any doubt stop nothing. On Neo4j the node and edge count is
   required, since the migration is checked against it: when it cannot be taken (it needs
   `cypher-shell` and `NEO4J_AUTH` as `<user>/<password>`, or `<user>/<password>/true`, in the
   `graph-db` service), the install stops here, before changing anything. It also stops here when
   that count is 0 nodes while PostgreSQL holds a graph, whatever the flags (`checkNothingToLose`):
   BloodHound writes a `MigrationData` node when it first starts on a graph, so it has never run on
   that Neo4j, and a migration could only replace the live graph with nothing. Derive the target
   image from the BloodHound version tag the Compose configuration names, without the `-bt<version>`
   of a BloodTrail image (a missing tag, or one that moves between releases, such as `latest` or
   `9.11`, stops the install unless `--image` is given, and it says that Docker Hub's tags carry no
   `v`). Stop when the BloodHound image the Compose files name, which a rollback starts, is neither
   on the host nor in a registry (`checkStockImage`), and when that image or the target is certainly
   of an older release than the one that last migrated the database: the newest entry of the
   database's own migration table is compared with the newest migration of the release, for the
   releases listed in [`schema.go`](internal/installer/schema.go) (`checkSchema`). Show all of this,
   with the image the container runs when that is another one than the Compose files name, and ask
   for confirmation (read from the terminal, so it works under `curl | sh`; `--yes` skips it).
2. **Back up.** Pull the target image if it is not on the host, so that a full disk or a registry's
   rate limit shows now and not after the migration. Then stream a `pg_dump` of BloodHound's
   application database and copy the Compose file and `.env` into `.bloodtrail/backups/<timestamp>`,
   then record an install manifest **before** changing anything, so a failure at any later point can
   still be rolled back. The manifest also records whether the install is about to create the
   `COMPOSE_FILE` entry and, if so, the list it will write, which rollback needs. A deployment that
   already runs BloodTrail but has lost its manifest gets a new one that records the stock image
   (read from the project without the installer's override) and the `pg` driver, since the stock
   image cannot start on `bloodtrail`; the install says that this is what a rollback will return to.
3. **Migrate Neo4j → PostgreSQL**, if the deployment uses Neo4j, with BloodHound's own migrator on
   its internal tool API (the port of the service's `bhe_metrics_port`, 2112 by default). The port
   is not published and the BloodHound image has no shell, so the installer reaches it through a
   throwaway `curl` container on one of the `bloodhound` service's Compose networks, the default one
   when the service is on it (`toolAPIEndpoint`), and never through a proxy, which Docker would
   otherwise hand the container from its client configuration. A service with a `network_mode`, or a
   `bhe_metrics_port` on loopback, cannot be reached that way and stops the install before it
   changes anything, and so does a tool API that does not answer, or whose migrator is not idle,
   when the installer asks it before the backup (`checkToolAPI`). It refuses to migrate onto an
   existing PostgreSQL graph unless `--replace-postgres-graph` is given, which empties the graph
   tables and ends the watermark lineage in one transaction ([§13.5](#135-the-lineage)), and aborts
   if BloodHound restarted during the migration, if the Neo4j recount afterwards fails, if
   PostgreSQL ends up with fewer nodes or edges than Neo4j, or if the logs show import errors. Up to
   five status requests in a row may fail before the wait is given up. A migration the installer
   stops waiting for is cancelled on the server (`PUT /pg-migration/cancel`), which would otherwise
   go on inserting into PostgreSQL: past `--migration-timeout`, after too many failed status
   requests, when the answer to the start itself was lost, and on a signal. Only a start the server
   refused is left alone. `SIGINT`, `SIGTERM` and `SIGHUP` all end the installer that way
   (`untilSignalled`): the first cancels what is under way, and a second `SIGINT` or `SIGTERM` ends
   the process at once. `SIGHUP` counts unless it is ignored, as under `nohup`. The Neo4j
   password is passed through the process environment, never on a command line.
4. **Switch.** **End the watermark lineage** ([§13.5](#135-the-lineage)), before anything names the
   BloodTrail image or driver, since the operator's own `docker compose up -d` could start
   BloodTrail from there on if the install stopped halfway. Write `docker-compose.bloodtrail.yml`
   (the image, `bhe_graph_driver=bloodtrail` and a `stop_grace_period` of 120 s, for the shutdown
   save of [§14.2](#142-the-snapshot-file), unless the operator's own configuration gives the
   service at least that or a value the installer cannot read, which the override, merged last,
   would replace) and add it to `COMPOSE_FILE` in `.env`, so that a plain `docker compose up -d`
   keeps loading it. An existing entry is extended in place, keeping its spelling; the override is
   added by its absolute path when every name in the list is absolute (so the list still loads from
   any directory Compose is run from), and by its relative name otherwise. Where there is no entry,
   writing one switches off Compose's own file discovery, so the new entry names exactly the files
   discovery had found and the installer has been addressing: the base file and, when there is one,
   the override Compose loads beside it (the first of `compose.override.yml`,
   `compose.override.yaml`, `docker-compose.override.yml` and `docker-compose.override.yaml`,
   whatever the base file is called), then the installer's own file, by relative names. (Compose
   resolves a relative name in `COMPOSE_FILE` against the directory it is run from, even under
   `--project-directory`, so the new entry ties the project to that directory. An operator who ran
   Compose with `--project-directory` from elsewhere against a project with no entry must run it
   from the project directory afterwards: from anywhere else Compose looks for the names there,
   stops with an error if they are missing, and loads files of the same names if it finds some.
   Writing the names as absolute paths by hand makes `--project-directory` work from anywhere again,
   and rollback finds its override under either spelling. Neither helps in a subdirectory of the
   project: a plain `docker compose` there finds the Compose file in the parent directory by
   discovery, takes variables from the `.env` beside it but not its `COMPOSE_FILE` entry, and so
   starts the stock image, which stops on the `bloodtrail` driver setting.) Every other line of
   `.env` is kept as it was, so adding the entry and removing it again gives the file back as it
   was, except that a missing final line break is added, and a `.env` the install had to create
   stays behind, empty. `.env` is written only when it changes, and replaced atomically: a new file
   beside it, given the old file's mode and owner, flushed and renamed over it, and the directory
   synced. A new `.env` goes by the Compose file (`handOver`, `newFileMode`): it is given that
   file's owner and group, or the group alone where the user may not give a file away, and takes its
   read permissions, whatever the umask. The group's are left out when the group could not be given,
   unless everyone can read the Compose file, and everyone's when the Compose file does not have
   them, so nobody the Compose file is closed to can read it; when somebody else may be left out,
   the install names the file and the commands that open it. The override, which holds no secret, is
   readable by everyone. The replacement keeps a symbolic link, but not extended attributes or ACLs;
   a hard link to it is lost, because the new file takes the name and the other name keeps the old
   contents; and a `.env` that is itself a mount point cannot be replaced. Then set the
   `database_switch` row and start the deployment with `docker compose up -d`. The operator's own
   Compose file is never edited.
5. **Verify.** Check that the driver setting BloodHound will read (step 1) names `bloodtrail`, wait
   for the container's *current* run to log `BloodTrail driver active` (an earlier run's line does
   not count), and wait for `/api/version` to answer. That line is at Info, which BloodHound's
   `log_level` (environment or mounted file) hides at `WARN` or `ERROR` unless
   `BLOODTRAIL_LOG_LEVEL` is `info` or `debug` (`infoLinesHidden`). The check then requires the
   container to run the image the Compose files name instead, and says so; with the driver setting on
   `bloodtrail`, an image without the driver stops at startup, so its API never answers. The API is
   looked for at `--api-url`, or without it where the project publishes the service's port 8080, or
   at `http://127.0.0.1:8080`; this request, which carries nothing, does not verify the server's
   certificate, while the smoke test's login does. An address the installer worked out itself is
   asked directly; the shell's proxy settings apply only to one given with `--api-url`. A current
   run whose log says the engine is off (that line with `engine` false, or an `engine disabled`
   error) gets a warning that quotes the line, not a failure (`engineOffLine`). With
   `--admin-password` (for test systems only: it permanently adds a fictional domain), also upload a
   small domain and search for it. If the domain was already there before the upload, the search
   cannot show that this run's ingest reached the graph, so the smoke test is reported as
   **inconclusive**, a warning that does not fail the verification, never as a pass. A deployment
   that bloodhound-cli made (its Compose file labels the service `bhce_bloodhound`) gets a last line
   saying that this tool's own `up` and `resetpwd` name that file with `-f`, and so start the stock
   image, and to run `docker compose up -d` instead.

**Reading the project the way Compose does.** Every installer command names its files with `-f`,
which makes Compose ignore both `COMPOSE_FILE` and its own file discovery, so the installer has to
reproduce exactly the list Compose loads for the operator; otherwise `up -d` would recreate the
operator's services without the settings kept in the files it missed. When `.env` sets
`COMPOSE_FILE`, that is the list, in order, repeats included. Otherwise it is Compose's discovery:
the first of `compose.yaml`, `compose.yml`, `docker-compose.yml` and `docker-compose.yaml` in the
project directory, and the first override from the list in step 4. `.env` is read the way Compose's
own parser reads it: lines split at line feeds, each keeping its own carriage return; a UTF-8 byte
order mark skipped and written back; `export`, spaces around `=`, and the YAML-style
`COMPOSE_FILE: a.yml`; single and double quotes; an inline comment only after ` #`; and other keys'
quoted values followed across lines, so a `COMPOSE_FILE` line inside, say, a certificate is not the
entry.

`install` stops before changing anything whenever it cannot be sure which files Compose loads: a
`COMPOSE_PATH_SEPARATOR` line in `.env`; a `COMPOSE_FILE` entry that is set twice, has no value,
does not close its quotes on its line, has text after its closing quote, follows another value's
closing quote on the same line, has quotes inside an unquoted value, or uses escapes or `$`
interpolation; an entry that lists no files (`COMPOSE_FILE=` is not "unset" to Compose, which then
fails to load the project), has an empty or space-padded name, does not list the compose file given,
or lists a file that does not exist (other than the installer's own override, which a leftover entry
may name); with no entry, a compose file whose name Compose would not read back from the new one,
such as one with a `$` or a `:`; an entry whose first file is not in the project directory, or, with
no entry, a compose file outside it that the new entry would list first (Compose takes the first
file's directory as the project directory, which relative paths such as a `./pgdata` bind mount
resolve against, while the installer addresses the project through the directory of `.env`, so its
`up -d` could recreate a database on an empty directory); with no entry, a compose file other than
the one discovery picks, when the directory has one of the conventional names (with none of them
there, the new entry names the compose file given and the installer's override); a `.env` the
install has to change but this user cannot replace; and the shell settings of step 1. The message
names what it found, and usually what to change. `status`, `verify` and `rollback` still refuse a
`.env` they cannot read with certainty, but otherwise read forgivingly (the listed files that exist,
in order, with the compose file put first where the entry leaves it out; discovery for an entry that
names no file; the compose file given where discovery would pick another; the listed files alone
when the compose file is gone and the entry names others in its place; the last of several
`COMPOSE_FILE` lines, as Compose does), so they keep working on whatever an earlier install left
behind.

`bloodtrail rollback` (run through the same bootstrap one-liner as `install`, which does not leave
the CLI installed) shows what it will restore and asks for confirmation. It goes by the paths in the
manifest. When the project directory recorded there no longer exists, the project was moved, and
they are taken relative to the directory the manifest was found in; when it exists and is another
directory, this is a copy, and rollback stops (`locateInstallation`). It also stops, before changing
anything, when the recorded compose file is gone and `COMPOSE_FILE` lists no other in its place, and
when the shell sets `COMPOSE_ENV_FILES`, or a `COMPOSE_DISABLE_ENV_FILE` that is true or not a
boolean, under which its `up -d` would run without `.env`. A `COMPOSE_PROJECT_NAME` in the shell
that is not the installed project's name stops it too, since every command would then address
another project's containers; a project that got another name any other way, by a renamed directory
for instance, is only pointed out.

It then works out what `.env` becomes and reads the project as it will be with that `.env` and
without the override ([`restored.go`](internal/installer/restored.go)). From that it names the image
it will start, which is the one the Compose files name now and not necessarily the recorded one, and
notes when that is of an older release than the database. When the restored driver is Neo4j, the
project has no `graph-db` service and BloodHound's settings leave no doubt that it would look for
Neo4j there (`checkNeo4jIsThere`), it stops before asking and names `--keep-postgres`. Once
confirmed, it checks that it can replace `.env`, and pulls the images it will start if they are not
on the host (`ensureRestoredImages`), stopping if it cannot; when it leaves the restart to the
operator (below), a missing image is only pointed out. A project whose configuration cannot be read
is rolled back without these checks. All of this comes before the first change. Then rollback
restores the recorded driver setting and deletes the override file. For `.env` it goes by the
manifest, and writes the file only if it changes. An entry the install created is removed whole
while it still names just what the install wrote, which gives Compose its own file discovery back;
if the operator has changed the list since (added a file, say), only the installer's override comes
out, and rollback says so. An entry that was there before the install loses only the override,
whichever way the entry spells it. The installs of v0.1.0 to v0.1.2 recorded only that they created
the entry, not what they wrote into it; for those, rollback decides from the copy of `.env` in the
backup: an entry the backup already had loses only the override, and one it lacked goes whole while
it lists just what those versions wrote. v0.1.0 and v0.1.1 could also leave a second `COMPOSE_FILE`
line beside an operator's `export COMPOSE_FILE=` entry; rollback removes the one the install
appended and keeps the operator's, and refuses, before changing anything, when it cannot tell which
line is the install's. (Installs that took an empty `COMPOSE_FILE=` entry for none and wrote their
override into it get the empty entry back as it was spelled, with a warning that Compose fails on
it.) A restored entry that still lists a file that does not exist gets a note, since Compose cannot
load the project until it is put back or taken out.

Rollback then brings the deployment back up on the original image (`upRestored`):
`docker compose up -d`, then a restart of the `bloodhound` service unless `up -d` replaced its
container (it compares the container's id and start time before and after, and restarts when it
cannot read them). BloodHound reads the driver setting only when it starts, and `up -d` leaves a
container whose configuration has not changed running. That is what an install leaves that stopped
after BloodHound's migrator had run but before its own `up -d`: the migrator's last step,
`PUT /graph-db/switch/pg`, writes the row and also switches the running server onto PostgreSQL in
memory, so without the restart the original image would go on serving, and ingesting into, the
half-migrated PostgreSQL graph, and return to Neo4j only at its next restart, losing what arrived in
between. Rollback then ends the watermark lineage ([§13.5](#135-the-lineage)), also when that
restart fails, since a failed `up` can still have started the stock image. One case is left to the
operator: when the restored project's first `COMPOSE_FILE` file (or, with no entry left, the compose
file the install was given) is not in the directory of `.env`, Compose takes another project
directory than rollback would address, and a restart from rollback could recreate a service with its
data on a different host path. Rollback then does everything else, ending the lineage included, and
tells the operator that the deployment is still running as it was and to restart it with their own
`docker compose up -d` followed by `docker compose restart bloodhound` (`restartLeftToTheOperator`),
and, because the lineage ended while BloodTrail still ran, to end it again once the original image
is running (it prints the `psql` statement) or delete the snapshot file before starting BloodTrail
any way other than `bloodtrail install` (`lineageLeftToTheOperator`). It does not restore the
database dump or delete the migrated PostgreSQL graph: a deployment that started on Neo4j returns to
its untouched Neo4j graph, and anything imported while BloodTrail was active stays in PostgreSQL.
That is why a second install from Neo4j refuses until `--replace-postgres-graph` is given. When
BloodTrail's watermark table is in the database (`dbswitch.Store.HasWatermark`) and no migration
into it is recorded as unfinished (below), the refusal also points to `rollback --keep-postgres`,
saying what that check cannot rule out; when the check cannot be made, it names both
(`checkPostgresGraphEmpty`). `bloodtrail status` shows the configured and the running image, which
differ while an install or rollback is half done.

**Upgrading.** `install` refuses while an install manifest exists, and the override pins the
installed release's image, so moving to another BloodTrail release is a rollback followed by an
install. `bloodtrail rollback --keep-postgres` is that rollback: it restores the original image and
the Compose files and deletes the manifest like a plain one, but writes the `database_switch` row as
`pg`, so the original image comes back on the PostgreSQL graph BloodTrail kept rather than on the
graph the deployment had before the install. The operator then upgrades BloodHound the usual way, if
at all, and runs `install`, which finds the deployment on `pg` and migrates nothing; its manifest
records `pg` as the original driver, so its own rollback returns to PostgreSQL. `--keep-postgres`
keeps only a graph BloodTrail kept (`checkKeepPostgres`), and refuses before changing anything
otherwise: the install must have switched the deployment to BloodTrail (the row names it, or the
manifest records the switch, `Switched`), by which time any migration had passed every check; or it
must never have touched the PostgreSQL graph (`PostgresGraphChanged`, which an install saves as true
before it clears the graph or starts the migration), with no migration into that graph recorded as
unfinished, BloodTrail's watermark table showing that a BloodTrail server ran against it, and a
graph there, which is the reinstall after a plain rollback that the refusal above points here. The
record of an unfinished migration is kept in PostgreSQL itself, since a rollback deletes the
manifest: a row in the installer's own `bloodtrail_migration` table, written right after the
manifest records the change and before the graph is cleared or the migration starts
(`dbswitch.Store.MarkMigrationStarted`), and removed only in the statement that switches the row to
BloodTrail once every check has passed (`SetEndingMigration`); a truncate and a rollback leave it.
Without it, the sequence install, plain rollback, a reinstall with `--replace-postgres-graph` whose
migration fails, plain rollback, would leave a half-filled graph that the watermark table alone
cannot tell apart. The second way in remains the weaker: the watermark table only shows that a
BloodTrail server ran there once, and the marker covers only migrations by installers that write it,
so a graph a failed migration by an earlier release left, or one written since without BloodTrail,
passes. A manifest from before `PostgresGraphChanged` was recorded has only the row to go by. A
`--keep-postgres` rollback records itself in the manifest (`KeepPostgres`) before it writes the row,
so that a rerun after a failure is not refused over the `pg` row it wrote, which is also what
BloodHound's migrator leaves. Every failure of a rollback names the command that finishes it, with
the flag when it had it; a plain rollback run after an unfinished `--keep-postgres` one goes ahead,
and says first that it returns to the driver setting from before the install.

The operator guidance (pausing ingest during a migration, the memory limit, the snapshot directory
and ending the lineage after writing the graph without BloodTrail, Compose commands that name files
explicitly, and the cases in which the installer stops rather than guess at the Compose project) is
in the [README](README.md).

---

## 19. Limitations

- **One writer.** Changes made to PostgreSQL without going through BloodTrail are invisible to the
  running replica. The supported deployment is one BloodHound API server per database; a second
  BloodTrail server is detected (each server's counter values stop the other's snapshot saves) but
  not kept coherent ([§13.4](#134-one-writer)). A saved snapshot file is protected against other
  writers only by the lineage, which the installer ends around the stock image's time but which
  anything else writing the graph must end itself, or delete the file ([§13.5](#135-the-lineage)),
  and by the id-sequence check, which catches inserts but not updates or deletes, and the refusal of
  a file stamped ahead of the counter ([§13.6](#136-rows-inserted-behind-the-counter)). When
  rollback leaves the restart to the operator, it ends the lineage while BloodTrail still runs, and
  a load BloodTrail adopts before the restart lets it save a file that a BloodTrail started by hand,
  not by the installer, could later adopt, unless the operator ends the lineage again once the
  original image runs or deletes the file, as rollback tells them to ([§13.5](#135-the-lineage)).
- **The snapshot file needs the lineage column.** Its default, `gen_random_uuid()`, needs
  PostgreSQL 13. Where the column cannot be added, the counter still works but no snapshot file is
  written or adopted, and every start rebuilds from PostgreSQL ([§13.1](#131-the-counter)).
- **Slower writes.** Updating the replica adds roughly a quarter to write time in the write
  benchmark ([§12.4](#124-apply-step-by-step)). Loading the million-node graph took 9–16% longer end
  to end ([§17.1](#171-end-to-end)), and other uploads can pay more: +26% on the OpenGraph upload
  and +40% on the AD forest upload in the OpenGraph benchmark ([§17.5](#175-opengraph)). The updates
  happen one at a time.
- **Memory grows with the graph.** Everything is held in memory, so the RAM a deployment needs grows
  with its graph ([Section 15](#15-memory)).
- **At most 65,536 distinct property names, 4 GiB of property text, and 4,294,967,295 property values
  or kind labels.** Properties are indexed by a 16-bit name id and a 32-bit offset into one byte
  arena ([§6.2](#62-node-properties)), and each node's values and kinds by 32-bit offsets into one
  array of each. BloodHound itself declares about 200 names, but OpenGraph uploads choose theirs
  freely, so one that puts identifiers in property names can pass the first limit. The last is out
  of reach in practice: that many values would take about 103 GB. A graph past any cannot be loaded:
  every load fails with the reason in the log and is retried, and every query goes to PostgreSQL
  until the graph is back under it ([§14.1](#141-compaction)).
- **One property value can keep every query on PostgreSQL.** A number past what a `float64` can hold,
  as the value of a node's property, fails every load until it is changed
  ([Section 7](#7-loading-the-replica-from-postgresql)). The log names the node and the property.
- **Some writes cost a full reload**: free-form commands, updates or deletes by filters BloodTrail
  cannot list, writes with an unknown outcome, and writes through read transactions. A reload is
  adopted only once no write lands while it runs, so under writes that never pause for that long,
  a FALLBACK lasts until they do ([Section 7](#7-loading-the-replica-from-postgresql)).
- **A write that lost its connection is found by looking for it.** When a write fails without an
  answer from PostgreSQL, the engine waits for the transactions that could still commit it
  ([§12.6](#126-a-failed-write-postgresql-is-still-running)), and can only wait for those it sees. A
  statement that takes more than 250 ms after the failure to reach its server process is not seen,
  and if it then commits, the replica misses it until a later write names its rows or a full load
  runs. A role that may not see another role's activity sees such a statement only while it holds
  its table lock, and a server that refuses the query altogether leaves the engine in FALLBACK after
  such a failure until a restart. The wait costs the failed call 250 ms or more, at most 5 s.
- **Two residual write races inside a failed batch are not followed.** An objectid-keyed edge upsert
  whose endpoint node the replica has not applied yet (the upsert's own new endpoint, or one another
  write created whose apply has not run), and whose objectid another writer re-keys before the
  upsert is applied, cannot be named from read-back. Where the edge's OTHER endpoint can still be
  named, that no longer matters: read-back asks PostgreSQL for the edges on that endpoint and kind,
  stages what comes back together with the endpoint the row names by id, and so needs neither a
  reload nor a guess, whatever the write reported ([§12.3](#123-reading-back)). Two cases are left,
  both of which cost a reload for a write that returned cleanly and are skipped for one that
  returned an error: *neither* endpoint can be named (both objectids re-keyed, or both endpoints
  belonging to writes not yet applied), so there is nothing to anchor a query on; or the nameable
  endpoint is a hub, carrying more than 5,000 edges of that kind, which is more than one read-back
  query will scan while it holds the publishing mutex.
  The skip for a write that returned an error is deliberate: an unresolvable objectid is then the
  ordinary outcome of a node that was never created, and a fallback would rebuild the replica after
  every failed ingest batch carrying relationship upserts. So an upsert of one of those two shapes
  that committed cleanly inside a batch that later failed is skipped with the rest of that batch,
  and its edge stays out of the replica until a later write names it or a full load from
  PostgreSQL brings it in. With a snapshot directory configured a restart does not, because the
  replica saved at shutdown, edge still missing, is the snapshot file the next startup adopts. That
  skip is not narrowed further on purpose: read-back can see that a failed batch committed
  something, never which of its keys that something was, and a failed batch routinely lands earlier
  chunks while the endpoint it cannot name belongs to one still buffered, so every narrowing
  available would reload the replica after ordinary failed ingest windows where nothing is missing
  ([§12.3](#123-reading-back)). An endpoint the replica already holds is followed through the re-key
  either way.
- **Not every query is accelerated.** Queries outside the interpreter's subset, queries that sort
  text, queries with `$parameters`, Cypher spellings whose DAWGS translation BloodTrail does not
  reproduce exactly ([§11.2](#112-matching-dawgss-semantics)), `allShortestPaths` queries whose
  translation does not settle which answer PostgreSQL gives, variable-length patterns over kinds
  that have a self-loop, under the `legacy` dialect the variable-length shapes DAWGS v0.x translates
  wrongly and v1.0 correctly ([§11.2](#112-matching-dawgss-semantics)), queries whose translation has
  one of the mistakes the gate looks for, under v1.0 among them every named path beside a pattern
  predicate that DAWGS tests in a subquery ([§11.10](#1110-the-translate-gate)), queries reading a
  property that holds a number the replica cannot spell back (and under DAWGS v1.0 queries returning
  a node that holds one), an `allShortestPaths` over a range bounded above 1 with both endpoints bound
  under DAWGS v1.0.0 (BloodHound v9.10.0), and under v1.0.2 those whose endpoints DAWGS does not
  send to `all_shortest_paths_dag_v2` ([§11.7](#117-executing-the-pattern)), every query (Cypher,
  builder or pathfinding) on a database holding several graphs, and a query naming a kind that
  PostgreSQL has registered and the replica has not learned (a failed OpenGraph upload's source
  kind, say), or a node label PostgreSQL does not know either, go to PostgreSQL: correct, but not
  faster. Several of these rules decline more than strictly necessary, by design.
- **Plan-dependent PostgreSQL errors.** For a `shortestPath` without `s <> t`, DAWGS v0.x (v0.8.0
  through v0.9.3) checks for a start that is also an end with a test that reads only the edge of its
  first step: when it searches from the start side, whether an end node has an outgoing edge of the
  pattern's kinds; when it searches from the end side, as for the pre-built "Shortest paths to
  Domain Admins from Kerberoastable users", whether a start node has an incoming one. So whether
  PostgreSQL raises the error (22023) depends on its query plan, and it raises it more widely than
  BloodTrail's decline rule covers. Where PostgreSQL answers, the answers agree. Where it fails,
  BloodTrail still answers, with what v0.x's own search gives on a plan that does not trip the
  check, pinned by hand-computed rows. For a `shortestPath` within 15 steps that is also DAWGS
  v1.0's answer, since v1.0 restricts the check to the nodes the search starts from and answers;
  v1.0 is the independent reference a test compares it with, and the engine's decline rule covers
  every case it refuses. The plan, and so the error, follows the tables' statistics: on a small
  graph a query whose end nodes hold sessions answered before `ANALYZE` and failed after it, and the
  same query from 3 users to 2,000 computers answered where from 2,000 users to 3 computers it
  failed ([§11.7](#117-executing-the-pattern)). The same holds for a condition that fails on a row
  BloodTrail never examines, because no candidate source proposes it (a node of another kind, say):
  PostgreSQL may evaluate the condition there and fail the query, depending on its plan
  ([§11.4](#114-components-and-anchors)).
- **Traversal budgets under DAWGS v1.0.** v1.0 has no depth cap; instead PostgreSQL refuses a query
  whose traversal admits more states, or more estimated bytes, than a budget allows (SQLSTATE
  `54000`, "DAWGS traversal resource limit exceeded"). A variable-length pattern with no upper bound
  is charged, and so is a `shortestPath` or `allShortestPaths` with none, pathfinding included
  ([§9.1](#91-what-bloodhound-sends)); under v1.0.2, so is `all_shortest_paths_dag_v2`, bounded or
  not. The budget is two PostgreSQL settings, `dawgs.traversal_state_limit` and
  `dawgs.traversal_byte_limit`, which DAWGS's functions read, falling back to 100,000 states and
  64 MiB when they are unset. BloodHound v9.10.0 sets neither, so the fallback applies; v9.10.1
  passes 5,000,000 states and 2 GiB by default, which DAWGS v1.0.2 applies to every read and
  write it runs: as transaction-local settings inside an explicit transaction, and in autocommit,
  how BloodHound reads, as session settings it restores when the operation ends
  ([§5.1](#51-the-patch), [§5.4](#54-the-read-side)). BloodTrail never consults either: it
  answers within its own budgets ([§9.4](#94-limits-and-engineering-details),
  [§11.9](#119-budgets)). So where it serves the shape, it answers a query PostgreSQL refuses on
  its budget, with the answer PostgreSQL gives once the budget is lifted, up to the choice among
  tied shortest paths (below; a test pins it, [§16.2](#162-differential-tests-against-postgresql)),
  and where its own budgets run out it declines, and PostgreSQL refuses as it would without
  BloodTrail.
- **Shortest paths between two large endpoint sets.** When the starts and ends are not both few
  enough for the pair budget and neither side fits the side budget
  ([§9.3](#93-the-search-strategies)), only a `shortestPath` in Cypher is still searched, by
  strategy D, level by level from the smaller side until its `LIMIT` is reached; an
  `allShortestPaths` of that shape declines, whatever its `LIMIT` or depth bound, and so does a
  builder query, which has no work budget. For a Cypher query the interpreter raises each budget to
  the number of whole-graph searches its remaining work budget covers, where that is larger
  (`strategyBudgetOverrides`, [§11.9](#119-budgets)): about 80 on a graph of a million nodes and 2.4
  million edges, which lifts the side budget of 16 but not the pair budget of 4,096. Three pre-built
  queries are beyond both on such a graph, each searching from every node: "Shortest paths to Tier
  Zero / High Value targets", in both variants, and "Shortest paths to systems trusted for
  unconstrained delegation" (141 and 4,422 targets on a `bench/shgen` graph of that size,
  [Section 17](#17-performance)). They used to go to PostgreSQL under either dialect; strategy D now
  answers them. On that graph under BloodHound v9.10.1, measured one arm at a time on AC power and
  checked against a breadth-first oracle over PostgreSQL's own edges, it answers "Shortest paths to
  systems trusted for unconstrained delegation" with 1,000 rows in 415 ms of engine time, where
  PostgreSQL without the engine fails on its traversal limit (`54000`) after about 53 s, and each
  "Shortest paths to Tier Zero / High Value targets" query with 1,000 rows in 18 to 19 ms, identical
  by digest to PostgreSQL's own answer. Under v9.9.0 (the `legacy` dialect, 15-hop cap) it serves
  both Tier Zero queries too, and their answers pass the oracle. Under BloodHound v9.9.0 (DAWGS
  v0.9.3, which takes the `LIMIT` into its search and stops at 15 hops) PostgreSQL answered them in
  0.12 to 0.35 s on that graph. Under v9.10.1 (DAWGS v1.0.2, which finds every pair before applying
  the `LIMIT`, with no depth cap) it took up to about a minute and then answered, or refused the
  query on its traversal budget (`54000`), which BloodHound reports as an error: what it does
  without BloodTrail too. Strategy D still declines where its search outgrows the work budget, or
  its answer the live-row budget: without their `LIMIT`, these queries have far more pairs than that
  budget allows. Trying has a cost where the `LIMIT` never fills: with a start set narrowed by a
  property (users of one name, say), most nodes a search reaches are not starts, and strategy D can
  spend the whole work budget, 2²⁸ units, before it declines to PostgreSQL, where the same query
  used to go to PostgreSQL at once. Its rounds cost up to one full search from each node it searches
  from per hop to the farthest node that one reaches, plus one, on one thread. That is the bound; on
  the million-node graph it was not approached: a start set narrowed by a property whose `LIMIT`
  never fills (783 pairs within the depth cap, under `LIMIT 1000` and under `LIMIT 100000`) was
  answered in full in about 0.3 s, and one whose `LIMIT` fills in 0.22 s.
- **Other PostgreSQL errors BloodTrail answers.** Where PostgreSQL fails a query while running it,
  on some rows, BloodTrail may still answer a shape it serves anyway, and only where a test pins the
  answer to an independent reference: another DAWGS release that answers the query, or a
  hand-computed fixture. (A refusal on the budget above is not held to that rule: BloodTrail answers
  any charged shape it serves within its own budgets.) Besides the plan-dependent errors above, that
  covers BloodHound's pre-built Kerberoastable filters (`NOT COALESCE(u.gmsa, false) = true`, ...)
  under the `legacy` dialect over a user whose `gmsa` or `msa` holds text that is not a boolean:
  DAWGS v0.x casts it, and PostgreSQL runs that cast before the `hasspn` and `enabled` tests, which
  cost more, so the query fails (22P02). Where BloodTrail never examines that user, it serves the
  answer DAWGS v0.x would give without the failing cast, which a test pins against DAWGS v1.0's
  answer on a fixture; where it does, the same cast fails and it declines. A statement PostgreSQL
  rejects while analysing it fails whatever the data holds, so it is DAWGS's translation that fails,
  and BloodTrail declines it under that release (the bound-suffix paths and shadowed aliases of
  [§11.2](#112-matching-dawgss-semantics), a condition, an operand or a text function's argument
  whose type PostgreSQL refuses, and constant arithmetic it cannot compute while planning), even
  where no candidate would reach it; the empty list below is the one known exception.
- **Integers beyond 64 bits under DAWGS v1.0.** v1.0 fails a query whose answer holds one, such as
  `RETURN n` for a node holding 10000000000000000000, or −9223372036854776000, the canonical
  spelling of −2⁶³. Its property writes refuse such a number, but a database upgraded from an
  earlier release, or written by SQL, can hold one. Where BloodTrail serves the query it answers
  instead, with the number as a float, as DAWGS v0.x returned it
  ([§11.2](#112-matching-dawgss-semantics)); a test pins both sides, so a DAWGS release that starts
  answering these queries shows up as a difference.
- **An empty list under DAWGS v1.0.** v1.0 writes `n IN []` for a node variable as an expression
  PostgreSQL cannot type, so the query fails (SQLSTATE `42P18`). BloodTrail answers it as DAWGS
  v0.x did, with no rows for `n IN []` and every row for `NOT n IN []`; a test pins that answer,
  since PostgreSQL gives none. The same test on a relationship variable is declined.
- **Tied shortest paths and row order.** Where a pair has several shortest paths, a `shortestPath`
  returns one of them, and BloodTrail and PostgreSQL may pick different ones, equally short; DAWGS
  v1.0 states that the choice is unspecified (its `docs/shortest_path_tie_policy.md`). Without an
  `ORDER BY`, neither promises an order either, so a `LIMIT` there may keep different rows, as may
  one under an `ORDER BY` whose keys tie ([§11.8](#118-after-matching)). The differential tests
  compare such answers by what is determined: tied paths by node set, or by each path's endpoints
  and length; rows as sets or multisets, tied `ORDER BY` keys group by group, and a cut-off `LIMIT`
  by its number of rows.
- **Edge properties stay in PostgreSQL**, so every served answer that contains edges pays a round
  trip to fetch them; pathfinding answers fetch nodes too. That round trip runs on the engine's own
  four-connection pool, so a burst of such reads queues for those connections. And because those
  rows must agree with the view the rest of the answer came from, they are read inside a snapshot
  PostgreSQL took when the last `Apply` ended with no write open, and such an answer is declined
  while a write is open and no such snapshot is held: during the first write after an idle spell,
  while writes overlap, and once one write has been open five minutes
  ([§8.4](#84-completing-the-answer)).
- **Cancellation is checked in batches, not per row.** Every served read declines a request whose
  context is already done, and one cancelled while it runs stops at the next check of whatever was
  running — the interpreter's 1,024-unit work check, the path search's per-pair or per-BFS check, or
  a cursor's own. So a cancellation arriving with less than one batch of work left is not reported,
  which is also when PostgreSQL has already delivered that work ([§5.4](#54-the-read-side)).
- **Very wide queries decline sooner.** The live-row budget counts bytes as well as rows, so a query
  with dozens of columns, aggregates or pattern steps over hundreds of thousands of rows goes to
  PostgreSQL ([§11.9](#119-budgets)), and so does one with a list of more than 256 columns whatever
  its rows ([§11.10](#1110-the-translate-gate)).
- **A clock difference** from PostgreSQL ([§11.2](#112-matching-dawgss-semantics)): inside a
  condition, `datetime()`'s epoch accessors use the BloodHound server's clock, in whole seconds or
  milliseconds (returned as a column, they are declined).
- **Tied to BloodHound and DAWGS.** If BloodHound changes how it phrases queries or identifies the
  objects it writes, more queries may be declined and more writes may cause reloads: safe, but
  silent. The patch guard, the release checks and the installer's verification are the backstops.
  A DAWGS version the dialect table does not list (a new release, a `(devel)` build, or a `replace`
  pointing at a local checkout) turns the engine off, with one Error log line when
  `BLOODTRAIL_ENGINE` has it on, until it is vetted
  and listed ([§5.2](#52-registration-and-open), [§18.1](#181-the-image)).

---

## Appendix A: Settings

Environment variables on the BloodHound container, read once at startup. A malformed value stops
startup with an error naming the variable. The [README](README.md) is the operator reference.

| Setting | Default | Meaning |
|---|---|---|
| `bhe_graph_driver` | — | `bloodtrail` selects the driver (the installer sets it) |
| `BLOODTRAIL_ENGINE` | `on` | `off` (or `false`/`0`) sends every read to PostgreSQL; the replica is never built. Writes still increment the watermark |
| `BLOODTRAIL_SNAPSHOT_DIR` | unset | Directory for the snapshot file; unset means none is read or written. A file is used only while PostgreSQL is still in the lineage it names; anything that writes the graph outside BloodTrail must end the lineage or delete the file first ([§13.5](#135-the-lineage)) |
| `BLOODTRAIL_COMPACT_ENTRIES` | `65536` | Delta entries that trigger compaction; `0` = no bound on this dimension |
| `BLOODTRAIL_COMPACT_BYTES` | `512MiB` | Approximate delta bytes that trigger compaction; `0` = no bound; both `0` disables compaction |
| `BLOODTRAIL_MEMORY_LIMIT` | unset | Upper bound on the replica's estimated size, not on the memory of the process ([§7](#7-loading-the-replica-from-postgresql), [§12.5](#125-fallback), [§15.2](#152-what-the-estimate-leaves-out)) |
| `BLOODTRAIL_LOG_LEVEL` | unset | `debug`, `info`, `warn` or `error`; can only show *more* of BloodTrail's messages than BloodHound's own setting |
| `GOMEMLIMIT` | unset | Go's soft memory limit; recommended ([§15.3](#153-sizing-a-container)) |

Sizes accept a plain byte count or `KiB`/`MiB`/`GiB`/`TiB` (or `KB`/`MB`/`GB`/`TB` in powers of
1,000).

## Appendix B: Log messages

BloodTrail's messages start with `bloodtrail:`; debug messages appear with
`BLOODTRAIL_LOG_LEVEL=debug`, or when BloodHound's own log level is debug.

| Message | Level | Meaning |
|---|---|---|
| `BloodTrail driver active` (no prefix) | Info | The driver opened; its `mode` is logged before the startup self-check, so a later rejection shows only as the Error below ([§5.2](#52-registration-and-open)) |
| `dawgs version not recognised, engine disabled` | Error | Logged by `Open` when the engine is configured on: the linked DAWGS version (`dawgs`, empty when neither the build information nor a DAWGS function's source path names one) is not in the engine's dialect table, so the engine is off and every query goes to PostgreSQL ([§5.2](#52-registration-and-open)) |
| `dawgs behaviour does not match the expected rules, engine disabled` | Error | The startup self-check, run before the first load, found the linked DAWGS (`dawgs`) behaving unlike its dialect (`dialect`), each finding in `mismatches`, so the engine is off for good and every query goes to PostgreSQL ([§5.2](#52-registration-and-open)) |
| `dawgs self-check could not run, will retry` | Warn | A run of the startup self-check had a probe that could not reach PostgreSQL, and no mismatch; it runs again, `attempt` of `attempts`, and the last attempt rejects ([§5.2](#52-registration-and-open)) |
| `the database's ctype is not vetted for case mapping beyond ASCII` | Info | The startup case-mapping check (`checkCaseMapping`) found a provider, ctype, encoding or C library (`library_version`) other than a vetted libc UTF-8 one: `toLower()`/`toUpper()` over non-ASCII text, or with `case_mapping` `none` every case mapping and `(?i)`, go to PostgreSQL ([§11.2](#112-matching-dawgss-semantics)) |
| `could not read the database's ctype, case mapping goes to PostgreSQL` | Warn | That check failed (with `error`) in a way no later run gets past, or could still not reach PostgreSQL on the self-check's last attempt: every query that maps case goes to PostgreSQL for the life of the process ([§11.2](#112-matching-dawgss-semantics)) |
| `path engine served` | Info | A pathfinding request was answered from memory |
| `builder engine served`, `cypher engine served` | Debug | A builder or Cypher query was answered from memory; a Cypher query that ran a shortest-path search also names the `strategy` that answered it (`pairs`, `small_side` or `levels`, [§9.3](#93-the-search-strategies)): the engine serves at most one `shortestPath` or `allShortestPaths` pattern per query, so that is its search's strategy, and a query without one names none |
| `path engine declined`, `builder engine declined` | Debug | A query went to PostgreSQL, with a `reason` ([§8.3](#83-declines)); Cypher declines use the path-engine message |
| `write-through applied` | Debug | A committed write was applied to the replica |
| `segment stack merged` | Debug | More than 32 segments were merged into one ([§14.1](#141-compaction)) |
| `fallback entered` / `fallback exited` | Warn / Info | A write could not be followed, or failed and PostgreSQL had not finished with it after 5 s, BloodHound renamed or deleted a kind the replica names, a compaction failed, or engine work panicked (with `reason`) / a fresh replica was adopted |
| `the first load waits for a write PostgreSQL is still running` | Info | A process that was killed, or another session, left a statement that is writing the graph. The first load begins when it has ended, and until then PostgreSQL answers every query ([§12.6](#126-a-failed-write-postgresql-is-still-running)) |
| `cannot tell whether a previous process left a write running` | Warn | PostgreSQL refused the query the first load asks before it starts (with `error`); it loads all the same, and a write that a killed process left running would be missing until the next load ([§12.6](#126-a-failed-write-postgresql-is-still-running)) |
| `could not confirm that PostgreSQL has finished with a failed write` | Debug | A deferred write is still waited for because PostgreSQL could not be asked (with `error`); retried |
| `write-through apply panicked` | Error | `Apply` panicked after its write committed (with `panic` and `stack`); the engine enters FALLBACK with reason `apply panicked: …` and the write's caller sees success |
| `snapshot rebuild panicked` / `snapshot file boot panicked` / `compaction panicked` | Error | A background load, the boot's attempt to start from the snapshot file, or a compaction panicked (with `panic` and `stack`); the engine enters FALLBACK with reason `snapshot rebuild panicked: …` / `snapshot file boot panicked: …` / `compaction panicked: …` and keeps retrying the load. The file whose boot panicked is deleted |
| `snapshot rebuilt` | Info | A full load from PostgreSQL was adopted; `trigger` is `startup`, `fallback` or `manual` |
| `snapshot rebuild refused: exceeds memory limit` | Warn | The graph does not fit `BLOODTRAIL_MEMORY_LIMIT` together with room for one write: `needed` against `limit`. With `read_all=false` the load was ended early, and `nodes`, `edges` and `needed` are what it had come to by then. At most once per 10 minutes |
| `the memory limit leaves too little room for writes; PostgreSQL answers every query until the next load` | Warn | A second write within 10 minutes took the view over `BLOODTRAIL_MEMORY_LIMIT` (`needed`, `limit`), so the next load waits (`next_load_in`). At most once per 10 minutes ([§12.5](#125-fallback)) |
| `snapshot rebuild not adopted: another adoption already did its job` / `rebuild loop ended: another adoption already did its job` | Debug | A retry loop's load, or the loop itself, was no longer needed, because another rebuild had been adopted (`rebuildLoopNeeded`, [§12.5](#125-fallback)) |
| `boot load waiting for the default graph` | Debug | Expected on every startup |
| `snapshot file loaded` / `rejected` / `written` | Info | The file was used (with `replayed_writes` and `lineage`) / not used (with `reason`, or `error` for an unreadable or older-version file) / saved (with `watermark`, `lineage`, `node_id_seq`, `edge_id_seq`) |
| `snapshot file rejected`, reason `watermark lineage changed since the file was written` | Info | The file names another lineage than PostgreSQL's. Expected on the first boot after `bloodtrail install`, and against a different or reset database |
| `snapshot file rejected`, reason `rows were inserted since the file was written by a writer that did not advance the watermark` | Info | The counter still reads the file's stamp but an id sequence moved |
| `snapshot file rejected`, reason `the watermark counter was behind the file's stamp when this process started` | Info | PostgreSQL went back since the file was written, as a restored backup does (with `file_watermark`, `start_watermark`) |
| `snapshot file rejected`, reason `writes were counted after the file was written and before this process started` | Info | The process before this one ended without saving its last writes, as a crash does, or another server wrote (with `file_watermark`, `start_watermark`); rejected without waiting |
| `snapshot file rejected`, reason `the file holds another graph than the default one` | Info | The file was renamed or copied from another graph's (with `file_graph`, `default_graph`) |
| `snapshot file rejected`, reason `where PostgreSQL stood when this process started could not be read` | Info | The start-state read failed, so the checks it feeds cannot be made; no file is adopted this start (with `file_watermark`) |
| `snapshot file rejected`, reason `boot write buffer contradicts the file: …` | Info | A buffered boot write's counter contradicts the file (counted twice, at or below the stamp, or the counter below the stamp); rejected without waiting |
| `snapshot file rejected`, reason `boot write replay cannot be expressed as a delta: …` | Info | A buffered boot write's read-back met the one key it cannot resolve ([§12.3](#123-reading-back)); the view would otherwise be published missing a row |
| `snapshot file rejected`, reason `read pg watermark failed` / `read pg kind table failed` | Info | The adoption could not read PostgreSQL's counter and lineage, or its kind table (with `error`); the boot rebuilds from PostgreSQL instead ([§14.3](#143-boot)) |
| `snapshot file rejected`, reason `kind table disagrees with PostgreSQL's` / `the file names kinds PostgreSQL's kind table no longer holds` | Info | A kind id the file holds names another kind in PostgreSQL, or a name it holds sits under another id (the clash as `error`) / a kind the file names is gone from PostgreSQL (with up to five of them as `missing_kinds`, all counted in `missing_count`, and `file_kinds`, `pg_kinds`). Kinds PostgreSQL only added are merged in, not refused ([§14.3](#143-boot)) |
| `snapshot file not written` | Debug / Warn | A save was skipped; Warn when the counter holds values this process never resolved (reason `the watermark counter holds values this process never resolved: another BloodTrail server may be writing this database, or a bump's outcome was lost`, with `pg_watermark`, `resolved_through`, `resolved_exactly`), when the id-sequence positions could not be read, when a watermark bump failed while the file was being written (the file just written is deleted), when a write was applied during the probe, when a post-compaction save's delta holds only edges whose endpoints cannot be resolved (reason `the delta holds only edges whose endpoints PostgreSQL has not delivered and no applied write will: no later compaction can empty it, so a rebuild was requested`, with `segments`), or when folding the delta would drop a pending edge (reason `folding the delta would drop a delta edge whose endpoint PostgreSQL has not delivered, and the file cannot record that it is short`, with `pending_edges` and `segments`) |
| `snapshot file skipped` | Debug | A post-compaction save found writes layered on since the adoption; the next compaction's save covers them ([§14.2](#142-the-snapshot-file)) |
| `snapshot file write failed` | Warn | A save failed (`step` is `fold` or `write`); a failed directory sync after the rename is reported here too, with the complete file already in place |
| `the write path's own connection pool could not be created` | Warn | Logged once; watermark bumps and read-backs run on BloodHound's pool instead, where a write holding a connection can wait on another's ([§5.2](#52-registration-and-open)) |
| `served reads that need PostgreSQL rows keep declining: the write path has looked open, unchanged, for a long time` | Warn | At most once a minute, after five minutes in which no write applied or resolved while answers holding edges or paths declined (`unchanged_for`, `declines`, `writes_in_flight`, `unsettled_bump_failures`, `apply_epoch`); a count stuck above zero with no write running means a write was never resolved, and such answers go to PostgreSQL until it is resolved or the process restarts ([§8.4](#84-completing-the-answer)) |
| `could not export a PostgreSQL snapshot for served reads` | Warn | At most once every 30 seconds, at Debug otherwise (`clean point export failed`): a connection or export was refused, and is retried after 30 seconds, or a connection that had exported was lost, and is replaced at the next `Apply`, the one that found it making no clean point. Answers that need PostgreSQL's rows decline while a write is open and no snapshot is held ([§8.4](#84-completing-the-answer)) |
| `clean point made` / `clean point export failed` / `clean point snapshot refused` | Debug | A snapshot was exported and paired with the view (`duration`, the cost at the end of that `Apply`) / a connection or export failed within 30 seconds of the last Warn-level line / a read's import was refused and it took the check instead ([§8.4](#84-completing-the-answer)) |
| `answer completed inside a clean point` | Debug | A served answer read its PostgreSQL rows inside a clean point's snapshot; `write_open` is whether a write was open when it finished ([§8.4](#84-completing-the-answer)) |
| `the serving path's own connection pool could not be created` | Warn | Logged once; served reads complete their answers on BloodHound's pool instead, where a read holding a connection can wait on another's ([§8.4](#84-completing-the-answer)) |
| `watermark lineage DDL failed; no snapshot file will be written or adopted` | Warn | The `lineage` column could not be added; the counter still works |
| `could not read the watermark lineage; no snapshot file will be written from this rebuild` | Warn | A full load could not read the lineage; its replica is used but never saved |
| `could not read the watermark counter during the load; this rebuild did not account for it, so a snapshot file save may be refused as if another server were writing` | Warn | An adopted load could not read the counter, so the ledger was not rebased onto it ([§13.4](#134-one-writer)) |
| `could not record where PostgreSQL stood at start; no snapshot file will be adopted this start, and the boot will rebuild from PostgreSQL` | Warn | `Start`'s read of the counter and sequence positions failed, so the file checks that compare against it cannot be made |
| `snapshot file invalidated` | Info | A write reached PostgreSQL uncounted, so the file was deleted; also logged when a save deletes the file it had just written for that reason, and when the boot deletes a file whose loading panicked (reason `booting from it panicked`) |
| `snapshot file invalidation failed` / `snapshot file not invalidated` | Warn | That delete, or the directory sync that makes it durable, failed (with `removed`), or no file path could be worked out yet, so there was nothing to delete (reason `no snapshot file path resolved yet`); delete the file by hand before the next restart |
| `watermark bump failed` | Warn | The counter could not be incremented for a write |
| `the watermark row was missing and has been recreated in a new lineage; snapshot files saved before this are no longer accepted` | Warn | Somebody dropped or emptied `bloodtrail_watermark` under the running server; the next load made it again ([§13.3](#133-when-a-bump-fails)) |
| `the watermark row is missing and could not be recreated; every write costs a full rebuild until it is` | Warn | That failed (with `error`), and is tried again before the next load |
| `compaction failed` | Warn | The delta could not be folded into a new base (with `error`); the engine enters FALLBACK with reason `compaction failed: …` ([§14.1](#141-compaction)) |
| `compaction started` / `finished` / `discarded` | Info | Background compaction (a panic logs `compaction panicked`, above). `finished` carries `carried_edges`: delta edges re-carried because their endpoint has not arrived, which is what leaves the post-compaction save with a non-empty delta and no file to write ([§14.2](#142-the-snapshot-file)) |

## Appendix C: Code map

| Path | What it contains |
|---|---|
| [`driver.go`](driver.go) | Driver registration, `Open`, the ten overridden methods (seven from `graph.Database`, three driver capabilities), error classification for writes, `Close` |
| [`transaction.go`](transaction.go) | `wrappedTransaction`: read-side interception, context propagation, writes through read transactions |
| [`pg_read.go`](pg_read.go) | `pgRead`: the PostgreSQL read transaction, opened on its own goroutine when a read first needs it |
| [`node_query.go`](node_query.go), [`relationship_query.go`](relationship_query.go) | The recording query builders that offer structural queries and `FetchAllShortestPaths` to the engine |
| [`write_observer.go`](write_observer.go) | The write observers, key recording, `ensureBumped`, `cypherMutates` |
| [`write_outcome.go`](write_outcome.go) | Whether a write call's error proves that PostgreSQL has finished with the write |
| [`settings.go`](settings.go) | `BLOODTRAIL_*` settings and size parsing |
| [`internal/engine/engine.go`](internal/engine/engine.go) | `Engine`, states, the serving gate, decline reasons, full-load adoption, the path and Cypher entry points |
| [`internal/engine/load.go`](internal/engine/load.go) | `LoadSnapshot`: the full load from PostgreSQL |
| [`internal/engine/apply.go`](internal/engine/apply.go) | `Apply`, the candidates a kind-scoped delete re-reads, segment building, fallback entry and recovery |
| [`internal/engine/background_panic.go`](internal/engine/background_panic.go) | Recovering a panic in a background rebuild, the snapshot-file boot or compaction into FALLBACK |
| [`internal/engine/changes.go`](internal/engine/changes.go), [`changes_scope.go`](internal/engine/changes_scope.go) | `ChangeSet` and `WriteScope`: what a write touched |
| [`internal/engine/readback.go`](internal/engine/readback.go) | Reading touched keys, and the candidates of kind-scoped deletes, back after commit |
| [`internal/engine/readback_replaced.go`](internal/engine/readback_replaced.go) | Reading back the rows the view still holds under the identity of a row read back with another id |
| [`internal/engine/readback_identity.go`](internal/engine/readback_identity.go) | Reading back endpoints an upsert named by a property other than a plain objectid string: the comparison texts and arbiter-index probe PostgreSQL answers |
| [`internal/engine/edgekey.go`](internal/engine/edgekey.go) | Looking edges up by (start, end, kind) for read-back and hydration: the statement, the unique key's layout read from the catalog, and the default graph's own edge partition |
| [`internal/engine/writepool.go`](internal/engine/writepool.go) | The write path's own two-connection pool |
| [`internal/engine/servepool.go`](internal/engine/servepool.go) | The serving path's own four-connection pool, and its kind-table lookups |
| [`internal/engine/write_fence.go`](internal/engine/write_fence.go) | Waiting for PostgreSQL to finish with a write whose outcome is unknown, before it is applied or the graph is loaded |
| [`internal/engine/cleanpoint.go`](internal/engine/cleanpoint.go) | Clean points: the PostgreSQL snapshot held for the current view, and reads inside it |
| [`internal/engine/watermark.go`](internal/engine/watermark.go) | The watermark counter and its lineage column, the ledger of accounted counter values, the start-state and id-sequence checks, the file refusals, convergence, trust |
| [`internal/engine/boot.go`](internal/engine/boot.go), [`bootgap.go`](internal/engine/bootgap.go) | Startup: waiting for the default graph, the dialect self-check, file adoption (with the kind-table merge), the boot buffer |
| [`internal/engine/dialect/`](internal/engine/dialect) | The dialect table: which DAWGS versions get the `legacy` and `v1` rules, the linked version read from the build information (or, in a Go 1.26 test binary, from a DAWGS function's source path), and the expansion depth cap per dialect |
| [`internal/engine/dialect_check.go`](internal/engine/dialect_check.go) | The startup self-check (`CheckDialect`), decided once per process (`confirmDialect`), and the engine-off state a rejection leaves |
| [`internal/engine/case_mapping_check.go`](internal/engine/case_mapping_check.go) | The startup check of the database's ctype that settles how far `toLower()`/`toUpper()` are computed locally (`checkCaseMapping`) |
| [`internal/engine/persist.go`](internal/engine/persist.go) | Saving (stamping counter, lineage and sequence positions) and invalidating the snapshot file |
| [`internal/engine/compact.go`](internal/engine/compact.go) | Segment-stack collapse and background compaction |
| [`internal/engine/gate.go`](internal/engine/gate.go) | The translate gate, and reading which all-shortest-paths function a translation calls |
| [`internal/engine/gate_answer.go`](internal/engine/gate_answer.go) | Recognising a translation that PostgreSQL would answer differently from the query as written |
| [`internal/engine/gate_cache.go`](internal/engine/gate_cache.go) | Reusing a query text's gate verdict while every input of its translation is unchanged |
| [`internal/engine/serve_builder.go`](internal/engine/serve_builder.go) | Query-builder serving |
| [`internal/engine/serve_cypher.go`](internal/engine/serve_cypher.go) | Cypher budgets, result building, column typing |
| [`internal/engine/values_v1.go`](internal/engine/values_v1.go) | The DAWGS v1.0 value rules: number types, decoding stored JSON by spelling, the v1.0 object mapper |
| [`internal/engine/keys_v1.go`](internal/engine/keys_v1.go) | Reading DAWGS v1.0's column names, and what an `ORDER BY` name sorts by, off a query's translation |
| [`internal/engine/hydrate.go`](internal/engine/hydrate.go) | Fetching node and edge properties for answers |
| [`internal/engine/result.go`](internal/engine/result.go), [`rowresult.go`](internal/engine/rowresult.go) | Result cursors handed back to DAWGS |
| [`internal/engine/snapshot/`](internal/engine/snapshot) | `Snapshot`, `Builder`, `PropStore`, read indexes, value shapes and number spellings, `Segment`, `View`, `Fold`, the file format (version 3, with a header that can be read on its own) and its validation |
| [`internal/engine/traverse/`](internal/engine/traverse) | The shortest-path engine |
| [`internal/engine/recognize/`](internal/engine/recognize) | Query-builder shape recognizers |
| [`internal/engine/interpret/`](internal/engine/interpret) | The Cypher planner (`plan.go`), executor (`exec.go`, `expand.go`, `pipeline.go`), evaluator (`eval.go`, `value.go`), the PostgreSQL types of numbers (`sqlnum.go`), DAWGS v1.0's column names and the aliases it cannot translate (`names_v1.go`), the misplaced conditions of [§11.2](#112-matching-dawgss-semantics) (`translation_gaps.go`), ordered comparisons (`cypher_compare.go`) and text, equality and `size()` semantics (`text_v1.go`), the variable-length shapes DAWGS translates wrongly or cannot run (`expansion_suffix.go`), regex support (`regexfast.go`), case mapping by the database's verdict (`casemap.go`) |
| [`cmd/bloodtrail/`](cmd/bloodtrail), [`internal/installer/`](internal/installer) | The CLI and the install/rollback/status/verify logic |
| `internal/compose/`, `internal/dockerx/`, `internal/dbswitch/`, `internal/backup/`, `internal/manifest/`, `internal/toolapi/`, `internal/verify/` | Installer helpers: Compose files, Compose's discovery lists and `.env` read with Compose's own rules, running Docker, BloodHound's driver switch, ending the watermark lineage, the installer's record of an unfinished migration and the database's migration version, backups, the install manifest (including the `COMPOSE_FILE` entry an install wrote), the migration API, post-install checks |
| [`integration/`](integration), `internal/graphtest/` | The integration and differential test suites and their fixtures, including the OpenGraph replay and a runner for the installer's `psql` statements |
| [`bench/`](bench) | Benchmarks (`csrbench`, `pathbench`, `builderbench`, `cypherbench`, `applybench`) and graph generators (`adgen`, `shgen`, and `oggen`, an OpenGraph organization generator with its own benchmark script) |
| [`build/`](build) | Image build, end-to-end test and its OpenGraph phase (`e2e-opengraph.sh`), the script that derives the supported-version list |
| [`patches/`](patches) | The BloodHound patch |
| [`testdata/`](testdata) | Test fixtures: two graph datasets copied from DAWGS (`dawgs/`), BloodHound's pre-built and selector queries (`prebuilt/`), and the end-to-end OpenGraph uploads and extension schema (`opengraph/`) |

## Appendix D: Glossary

| Term | Meaning |
|---|---|
| **Anchor** | The node variable a pattern is matched from; its candidates are listed first |
| **Apply** | Folding a committed write's touched keys into the replica as a new segment |
| **Base snapshot** | The complete, immutable, array-packed copy of the graph beneath the segments |
| **BFS** | Breadth-first search: exploring a graph one ring of neighbours at a time |
| **Bitset** | A set of nodes stored as one bit per node; the type of that name in the code also holds small sets as a list |
| **Collation** | The rules a database uses to order text |
| **Commit** | The moment a transaction's changes become permanent and visible |
| **Compaction** | Folding the segments into a new base, in memory |
| **CSR** | Compressed sparse row: all edges stored in a few flat arrays |
| **Cypher** | The graph query language BloodHound uses |
| **DAWGS** | SpecterOps' library between BloodHound and its database |
| **Decline** | Passing a query, unchanged, to the PostgreSQL driver |
| **Dense id** | A node's position `0 … N−1` in the replica, assigned in database-id order |
| **Dialect** | The rule set the engine reproduces, `legacy` (DAWGS v0.8.0 to v0.9.3) or `v1` (v1.0.0, v1.0.2 and v1.0.3), chosen from the DAWGS version the binary links and confirmed at startup |
| **Differential test** | A test that asks BloodTrail and PostgreSQL the same question and compares the answers |
| **Driver** | Code that implements DAWGS's interfaces for one database |
| **FALLBACK** | The state in which every query goes to PostgreSQL while a fresh replica loads |
| **Fold** | Merging a base and its segments into a new base |
| **Lineage** | A random id kept beside the watermark counter and replaced, by the installer or the operator, whenever something other than BloodTrail may have written the graph; a snapshot file is used only within the lineage it names |
| **OpenGraph** | BloodHound's file format for data from systems other than Active Directory and Azure, with node and edge kinds of its own |
| **Pair filter** | The exact start/end pairs DAWGS hands PostgreSQL's bidirectional all-shortest-paths function, which then finishes each pair at its own distance |
| **Read-back** | Re-reading the rows a write touched, after it commits |
| **Segment** | One immutable layer of changes, keyed by database id |
| **SERVING** | The normal state, in which queries are offered to the replica |
| **Tombstone** | A segment entry saying "this id no longer exists" |
| **Trail** | A path that uses no edge twice |
| **Translate gate** | Running DAWGS's own SQL translator on a query before answering it from memory |
| **View** | A base plus its segments: what every query reads |
| **Watermark** | The counter every write increments first; the proof that a saved replica is complete |
| **Write-through** | Updating the replica as part of every write, before the write call returns |
