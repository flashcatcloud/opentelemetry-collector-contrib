# Design Red Flags

Quick-reference checklist for code review and self-review based on "A Philosophy of Software Design".

## Module Design

| Red Flag | Description | Fix |
|----------|-------------|-----|
| **Shallow module** | Interface complexity rivals or exceeds functionality hidden | Merge with related modules or expand functionality behind the interface |
| **Information leakage** | Same design decision appears in multiple modules | Consolidate the knowledge into one module |
| **Temporal decomposition** | Modules split by execution order, not information boundaries | Restructure around what information each module hides |
| **Pass-through method** | Method does nothing but forward to another | Call the lower layer directly or merge layers |
| **Pass-through variable** | Variable threaded through many layers, used in one | Use context object, global config, or restructure |
| **Same layer abstraction** | Adjacent layers operate at the same level of detail | Merge them or rethink the boundary |

## Interface Design

| Red Flag | Description | Fix |
|----------|-------------|-----|
| **Too many parameters** | Method takes 4+ parameters | Group into config struct/object or rethink the abstraction |
| **Specialized interface** | Interface only works for one specific use case | Generalize without over-engineering |
| **Leaky abstraction** | Caller must understand internals to use the module correctly | Pull complexity down, improve information hiding |
| **Conjoined methods** | Two methods must always be called together | Merge them or rethink the interface |
| **No-op majority** | Over half of implementations return zero/no-op for a method | Move behavior to caller/orchestrator; it doesn't belong on this interface |
| **Trigger bundling** | Unrelated behaviors grouped because they share a trigger condition | Analyze each behavior's information boundary independently |

## Implementation

| Red Flag | Description | Fix |
|----------|-------------|-----|
| **Excessive exceptions** | Many different exception types for similar situations | Define errors out of existence, aggregate, or mask |
| **Repetitive code** | Similar logic appears in multiple places | Extract into a shared method or module |
| **Special cases everywhere** | Many if/switch branches for edge cases | Redesign to define away special cases |
| **Complex control flow** | Deeply nested conditions, early returns mixed with late returns | Simplify structure, extract helper methods |

## Comments & Naming

| Red Flag | Description | Fix |
|----------|-------------|-----|
| **Comment repeats code** | Comment restates what the code already says | Rewrite to explain *why*, not *what* |
| **Vague name** | Generic name like `data`, `result`, `handle`, `process` | Choose a name that creates a precise mental image |
| **Name needs comment** | A variable/function requires explanation beyond its name | Rename to be self-explanatory |
| **Inconsistent naming** | Same concept has different names in different places | Pick one term and use it everywhere |
| **No interface comment** | Public API lacks documentation of behavior, side effects, constraints | Add comments describing what (not how) |

## Process

| Red Flag | Description | Fix |
|----------|-------------|-----|
| **Tactical programming** | "Just make it work" mentality, ignoring design | Slow down, invest in design improvement |
| **Single option design** | Jumped to the first solution without considering alternatives | Design it twice — evaluate at least two approaches |
| **Performance intuition** | Optimizing without measuring | Profile first, then optimize bottlenecks |
| **Deferred cleanup** | "We'll fix it later" (and you won't) | Improve design now, even incrementally |
