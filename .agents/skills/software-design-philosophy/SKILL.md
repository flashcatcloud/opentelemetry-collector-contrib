---
name: software-design-philosophy
description: >-
  Software design philosophy guide based on John Ousterhout's "A Philosophy of Software Design."
  Apply to code review, architecture decisions, API design, module decomposition, and daily coding.
  Guides toward deep modules, information hiding, complexity reduction, and strategic programming.
  Trigger when the user mentions "code is too complex", "how to split modules", "interface design",
  "reduce coupling", "deep/shallow modules", "information leakage", "error handling", "code readability",
  "design philosophy", "pull complexity down", "define errors out of existence", or similar topics.
  Also trigger for any code review where design quality feedback is requested.
---

# Software Design Philosophy

> Source: John Ousterhout, *A Philosophy of Software Design*

Core premise: **the greatest limitation in writing software is our ability to understand the systems we create.** The primary goal of software design is to reduce complexity.

## Complexity

Complexity is anything about a system's structure that makes it hard to understand and modify. It manifests as:

| Symptom | Description |
|---------|-------------|
| **Change amplification** | A simple change requires touching many places |
| **Cognitive load** | Developer must know too much to complete a task |
| **Unknown unknowns** | It's unclear what code needs to change (the worst) |

Complexity is caused by **dependencies** (code can't be understood in isolation) and **obscurity** (important information is not obvious).

**Complexity is incremental**: not caused by a single catastrophic error — it accumulates through thousands of small decisions. Adopt a **zero-tolerance** mindset; every bit of "minor" complexity matters.

Two ways to fight it:
1. **Encapsulate** complexity behind modular interfaces
2. **Eliminate** complexity by making code simpler and more obvious

## Strategic vs. Tactical Programming

- **Tactical**: ship features fast, fix later. Complexity accumulates rapidly.
- **Strategic**: invest 10-20% extra time per task in design quality. Pays off within months.

Working code is not enough. Every change is an opportunity to improve or degrade the design. The increments of software development should be **abstractions**, not features.

## Deep Modules

The most important design principle. A module's value = functionality provided / interface complexity.

```
Deep module:            Shallow module:
┌──────────────┐        ┌──────────────────────────┐
│   narrow     │        │     wide interface        │
│   interface  │        └──────────────────────────┘
├──────────────┤        ┌──────────────────────────┐
│              │        │  little functionality     │
│   lots of    │        └──────────────────────────┘
│   hidden     │
│   function-  │
│   ality      │
│              │
└──────────────┘
```

**Prefer deep modules**: simple interface, rich functionality. Classic example: Unix file I/O — 5 syscalls (open, read, write, lseek, close) handle enormous complexity.

**Avoid shallow modules**: complex interface relative to what they hide. Splitting a module into many tiny classes often creates shallowness.

Design interfaces so the **most common usage is as simple as possible**. A simple interface matters more than a simple implementation.

## Information Hiding

Each module should encapsulate design decisions (data structures, algorithms, error handling strategies) behind its interface. Ask:

- What knowledge can this module hide from the rest of the system?
- What is the minimum a caller needs to know?

**Information leakage** (a red flag) happens when a design decision is exposed across multiple modules. Temporal decomposition — splitting modules by execution order rather than by information boundaries — is a common cause.

**Fixing leakage**: merge shared knowledge into a single module. If merging isn't possible, unify the shared information behind a single deep module.

## General-Purpose Modules Are Deeper

Slightly general-purpose interfaces are usually simpler and deeper than special-purpose ones. Test with:

- What is the simplest interface covering all current needs?
- In how many situations will each method be used?
- Is this API easy to use for my current needs?

General-purpose doesn't mean over-engineering. It means the interface doesn't encode assumptions about specific use cases. The implementation can do only what's currently needed — don't over-build.

## Different Layer, Different Abstraction

Adjacent layers should operate at different abstraction levels. If two layers have similar abstractions, the layering is wrong. Red flags:

- **Pass-through methods**: a method that does little but forward arguments to another method
- **Pass-through variables**: a variable threaded through many layers but used in only one

Solutions: call the lower layer directly, merge layers, or redistribute functionality.

## Pull Complexity Downwards

When complexity is unavoidable, absorb it inside the module rather than pushing it to callers. A module has many users but few developers — simpler interface benefits more people.

Anti-patterns to avoid:
- Turning hard decisions into configuration parameters and pushing them to sysadmins
- Throwing exceptions for uncertain conditions and letting callers handle them

## Together or Apart?

Decide by evaluating the impact on complexity:

- **Bring together** if: they share information, simplify the interface, or eliminate duplication
- **Keep apart** if: they are unrelated, or separating makes each independently simpler
- **Always separate** general-purpose code from special-purpose code

## Define Errors Out of Existence

Exception handling is a major source of complexity. Reduce it:

1. **Define away**: make the normal behavior handle edge cases (e.g., `delete(key)` succeeds even if key doesn't exist; `substring(start, end)` auto-clips out-of-bounds)
2. **Mask**: handle errors internally rather than propagating (e.g., TCP retransmission)
3. **Aggregate**: one handler for many error sources rather than per-call handling
4. **Crash**: for truly unrecoverable situations, fail fast with diagnostic info

This is not about ignoring errors — it's about **designing better semantics so error conditions simply aren't errors**. Errors that truly require reporting must still be handled properly.

## Design It Twice

For every significant decision, consider at least two fundamentally different approaches. Even if the first idea seems great, force yourself to think of an alternative. Compare them on:
- Interface simplicity
- Flexibility for future changes
- Performance characteristics
- Implementation complexity

## Comments

Comments capture information in the designer's mind that **code cannot express**: rationale, invariants, constraints, non-obvious behavior.

### Comment Layers
- **Interface comments**: describe *what* and *why* — no implementation details
- **Implementation comments**: explain *how* and *why this approach*
- **Cross-module comments**: document design decisions and dependencies that span module boundaries

### Principles
- Comments should describe things not obvious from the code
- Use different words from those in the code
- Write interface comments before implementation (comments-first design)
- Low-level comments add **precision**; high-level comments add **intuition**
- Don't repeat the code; augment it

If you can't write a clear comment, the design itself probably has a problem.

## Naming

Good names reduce complexity. A name should:
- Be precise — create a clear image of the entity
- Be consistent — same name for the same concept everywhere
- Avoid generic names (`data`, `info`, `tmp`) unless scope is tiny

If a name requires a comment to explain it, the name is wrong. If you struggle to find a precise, intuitive name, the design itself may be flawed.

## Consistency

Apply consistently across the codebase:
- Design patterns and conventions
- Naming schemes
- Interface styles
- Coding style

Document conventions and enforce them with tooling. Don't break consistency for "better" unless the improvement is significant enough and the old way can be fully replaced.

## Code Should Be Obvious

Obvious code can be read quickly without deep study. Achieved through:
- Consistent formatting and style
- Good naming
- Precise comments where needed
- Simple control flow

Best detected through code review — your own code always seems obvious to you.

## Performance and Clean Design

Clean design and high performance are compatible. Approach performance:
1. Measure first, identify bottlenecks
2. Optimize the critical path with fundamental changes (caching, better data structures, algorithmic improvements)
3. Don't sacrifice clarity for micro-optimizations

## Design Principles Summary

1. Complexity is incremental — sweat the small stuff.
2. Working code isn't enough.
3. Make continual small investments to improve system design.
4. Modules should be deep.
5. Interfaces should make the most common usage as simple as possible.
6. A simple interface matters more than a simple implementation.
7. General-purpose modules are deeper.
8. Separate general-purpose and special-purpose code.
9. Different layers should have different abstractions.
10. Pull complexity downward.
11. Define errors (and special cases) out of existence.
12. Design it twice.
13. Comments should describe things not obvious from the code.
14. Software should be designed for ease of reading, not ease of writing.
15. The increments of software development should be abstractions, not features.

## Pitfalls: Principles Applied to Wrong Scope

Design principles are correct in isolation but cause harm when applied to the wrong boundary.

### "Pull complexity downwards" requires ownership analysis

Before pushing logic into a module, ask: **does this module own this complexity?** A module should only absorb complexity within its information boundary. Pushing unrelated complexity down creates bloated interfaces and context pollution.

Anti-pattern: a `TimeSeriesSQLStrategy` gains a `GenerateOriginSQL` method because origin SQL is "also SQL". But origin SQL is a fixed-format raw log query unrelated to aggregation — the strategy doesn't own this concern, and 4 of 5 implementations return empty string.

**Check**: before absorbing, verify the decision actually **varies across implementations**.

### "Together or Apart?" is per-concern, not per-trigger

When multiple special behaviors share the same trigger condition (e.g., `func == "count"` triggers both QPS and origin SQL), analyze each behavior independently:

- Does it share information with the module's core responsibility?
- Does it vary across implementations?

If one shares information and another doesn't, they belong in different places — even though they fire on the same condition.

### Interface method litmus test

After designing an interface, check each method:

1. **No-op majority** — do most implementations return zero value? → method doesn't belong here
2. **Fixed behavior** — does the result vary across implementations, or is it constant? → constant logic belongs in the orchestrator
3. **Context pollution** — does the method require fields unrelated to the interface's purpose? → wrong abstraction boundary

## Applying These Principles

When **writing code**, ask yourself:
- Does this module hide complexity or expose it?
- Is this interface deeper than necessary? Can it be simpler?
- Am I programming strategically or tactically?

When **reviewing code**, check for red flags — see [red-flags.md](red-flags.md).

When **designing**, consider at least two approaches and evaluate trade-offs.

When **refactoring**, every change should leave the design better than before.
