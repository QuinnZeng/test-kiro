# Skill Structure

> 📚 Documentation explaining the organization and usage of the create-flink-warehouse-job skill

---

## Overview

This skill follows a **progressive disclosure** design pattern, loading information only when needed to optimize context window usage.

---

## Directory Structure

```
create-flink-warehouse-job/
│
├── SKILL.md                          # Main skill definition (required)
│   └── Always loaded when skill triggers
│
├── README.md                         # User-facing documentation
│   └── Overview, features, quick start
│
├── QUICK_REFERENCE.md                # Quick lookup card
│   └── Code patterns, configurations, decisions
│
├── CONSTRAINTS.md                    # Limitations and constraints
│   └── SQL support, type limits, resource requirements
│
├── STRUCTURE.md                      # This file
│
├── UPDATE_SUMMARY.md                 # Version history
│
│
├── scripts/                          # Executable scripts
│   └── generate_flink_job.py         # Automated job generation
│
│
├── references/                       # Reference documentation (loaded as needed)
│   ├── data_warehouse_layers.md      # ODS/DWD/DWS/ADS definitions
│   ├── flink_starrocks_integration.md # Integration patterns
│   ├── flink_starrocks_type_mapping.md # Type mapping reference
│   └── join_optimization.md          # JOIN strategy guide
│
│
├── assets/                           # Code templates (never loaded to context)
│   ├── bean_template.md              # Java Bean template
│   ├── flink_job_template.md         # Flink job template
│   └── stream_load_sink_template.md  # Stream Load sink template
│
│
└── examples/                         # Usage examples
    └── example_usage.md              # 4 detailed examples
```

---

## Loading Strategy

### Level 1: Always Loaded (Trigger Time)

**Size**: ~100 words (metadata only)

**Purpose**: Determine if skill should be triggered

**Content**:
- Skill name: `create-flink-warehouse-job`
- Description: When to use the skill

---

### Level 2: On Skill Activation

**Size**: ~5KB

**Purpose**: Understand workflow and execute tasks

**File**: `SKILL.md`

**Content**:
- Complete workflow steps
- When to load references
- When to use templates
- Important notes and constraints

**Load time**: When user requests Flink job generation

---

### Level 3: As Needed (Reference Files)

**Size**: 5-15KB each

**Purpose**: Detailed implementation guidance

**Files**: `references/*.md`

**Loading rules**:
| When to Load | File |
|--------------|------|
| SQL has JOIN operations | `references/join_optimization.md` |
| User asks about layers | `references/data_warehouse_layers.md` |
| Generating Bean class | `references/flink_starrocks_type_mapping.md` |
| Implementing integration | `references/flink_starrocks_integration.md` |

---

### Level 4: Never Loaded to Context (Templates)

**Size**: 10-20KB each

**Purpose**: Code generation templates

**Files**: `assets/*.md`

**Usage**: Read and copy directly to output

**Why never loaded**:
- Too large for context window
- Used only for code generation
- Copied directly to user's project

---

## File Responsibilities

### Core Documentation

| File | Purpose | Size | Load Frequency |
|------|---------|------|----------------|
| `SKILL.md` | Main skill definition | ~5KB | On activation |
| `README.md` | User documentation | ~8KB | Never (user reference) |
| `QUICK_REFERENCE.md` | Quick lookup | ~4KB | Never (user reference) |
| `CONSTRAINTS.md` | Limitations | ~10KB | When encountering constraints |
| `STRUCTURE.md` | This explanation | ~3KB | Never (user reference) |
| `UPDATE_SUMMARY.md` | Version history | ~3KB | Never (user reference) |

---

### Scripts

| File | Purpose | Usage |
|------|---------|-------|
| `generate_flink_job.py` | Automated generation | `python scripts/generate_flink_job.py <sql_file>` |

**Functions**:
- `parse_sql()` - Parse SQL statement
- `generate_bean_class()` - Generate Java Bean
- `generate_flink_job()` - Generate Flink job
- `generate_stream_load_sink()` - Generate sink

---

### References

| File | Purpose | Size | When Loaded |
|------|---------|------|-------------|
| `data_warehouse_layers.md` | ODS/DWD/DWS/ADS definitions | ~6KB | When organizing code |
| `flink_starrocks_integration.md` | Integration patterns | ~12KB | When implementing JOIN or logging |
| `flink_starrocks_type_mapping.md` | Type mapping | ~8KB | When generating Bean |
| `join_optimization.md` | JOIN strategies | ~10KB | When SQL has JOIN |

**Content organization**:
- Concept explanations
- Implementation patterns
- Code examples
- Best practices

---

### Assets (Templates)

| File | Purpose | Size | Usage |
|------|---------|------|-------|
| `bean_template.md` | Java Bean structure | ~10KB | Copy and customize |
| `flink_job_template.md` | Flink job structure | ~15KB | Copy and customize |
| `stream_load_sink_template.md` | Stream Load implementation | ~12KB | Copy and customize |

**Template structure**:
- Complete code skeleton
- TODO markers for customization
- Comments explaining sections
- Example usage

---

### Examples

| File | Purpose | Size | When Loaded |
|------|---------|------|-------------|
| `example_usage.md` | 4 detailed examples | ~20KB | When user asks for examples |

**Examples included**:
1. Simple ETL (ODS to DWD with broadcast)
2. Aggregation (DWD to DWS with windows)
3. Large dimension JOIN (dimension query)
4. Custom functions (UDF placement)

---

## Information Architecture

### No Duplication Principle

**Rule**: Each piece of information exists in exactly one place.

**Examples**:

| Information | Location | Not In |
|-------------|----------|--------|
| JOIN decision matrix | `references/join_optimization.md` | SKILL.md (only referenced) |
| Broadcast stream constraint | `references/join_optimization.md` | CONSTRAINTS.md (only summary) |
| Bean class structure | `assets/bean_template.md` | Not in type mapping |
| Checkpoint configuration | `QUICK_REFERENCE.md` | Not in SKILL.md |

**Why**:
- Reduces maintenance burden
- Avoids inconsistencies
- Optimizes context usage

---

### Progressive Disclosure Flow

```
User: "Generate Flink job for SQL with JOIN"
    ↓
CodeBuddy: Load SKILL.md
    ↓
CodeBuddy: Parse SQL, detect JOIN
    ↓
CodeBuddy: Load references/join_optimization.md
    ↓
CodeBuddy: Ask user for JOIN strategy
    ↓
CodeBuddy: Read assets/bean_template.md
    ↓
CodeBuddy: Read assets/flink_job_template.md
    ↓
CodeBuddy: Generate output
```

---

## Search Patterns

CodeBuddy uses grep search to find information:

### In SKILL.md

```
Search: "JOIN"
Find: "Load references/join_optimization.md"

Search: "Bean"
Find: "Use template from assets/bean_template.md"

Search: "logging"
Find: "See references/flink_starrocks_integration.md"
```

### In references/

```
Search in join_optimization.md: "broadcast"
Find: Broadcast stream implementation

Search in flink_starrocks_integration.md: "latency"
Find: Logging patterns with latency
```

---

## Maintenance Guidelines

### When to Update Each File

| File | Update When |
|------|-------------|
| `SKILL.md` | Workflow changes, new features |
| `README.md` | Features added, examples change |
| `QUICK_REFERENCE.md` | Patterns or configurations change |
| `CONSTRAINTS.md` | New limits discovered |
| `references/*.md` | Best practices evolve |
| `assets/*.md` | Template structure changes |
| `examples/*.md` | New use cases needed |

---

### File Size Guidelines

| File Type | Target Size | Max Size |
|-----------|-------------|----------|
| SKILL.md | < 5KB | 10KB |
| Reference files | < 15KB | 20KB |
| Asset files | < 20KB | 30KB |
| Example files | < 25KB | 40KB |

**Why**: Ensure efficient loading and context usage

---

## Usage Patterns

### Pattern 1: Simple SQL (No JOIN)

```
Load: SKILL.md
Use: assets/bean_template.md
Use: assets/flink_job_template.md
Generate: Bean + Job
```

---

### Pattern 2: SQL with JOIN (Broadcast)

```
Load: SKILL.md
Load: references/join_optimization.md
Ask: JOIN strategy
Use: assets/bean_template.md
Use: assets/flink_job_template.md
Generate: Bean + Job + Dimension Bean
```

---

### Pattern 3: SQL with JOIN (Dimension Query)

```
Load: SKILL.md
Load: references/join_optimization.md
Load: references/flink_starrocks_integration.md
Ask: JOIN strategy
Use: assets/bean_template.md
Use: assets/flink_job_template.md
Use: assets/stream_load_sink_template.md
Generate: Bean + Job
```

---

### Pattern 4: User Asks for Examples

```
Load: examples/example_usage.md
Show: Relevant example
```

---

## Extension Points

### Adding New Features

1. **New SQL operation**:
   - Update `scripts/generate_flink_job.py`
   - Add example in `examples/example_usage.md`
   - Update `CONSTRAINTS.md` if needed

2. **New JOIN strategy**:
   - Add to `references/join_optimization.md`
   - Update decision matrix
   - Add example

3. **New template**:
   - Create `assets/new_template.md`
   - Reference in `SKILL.md`
   - Add example usage

---

### Adding New Documentation

1. **New reference**:
   - Create in `references/`
   - Reference in `SKILL.md`
   - Keep < 15KB

2. **New example**:
   - Add to `examples/example_usage.md`
   - Or create new file if complex

---

## Quality Checklist

### Documentation Quality

- [ ] Clear purpose and scope
- [ ] Consistent formatting
- [ ] No broken references
- [ ] Code examples are complete
- [ ] Best practices included
- [ ] Troubleshooting guide provided

### Code Quality

- [ ] Templates are complete
- [ ] TODO markers are clear
- [ ] Comments are helpful
- [ ] Error handling included
- [ ] Logging is comprehensive

### Organization Quality

- [ ] No duplication
- [ ] Progressive disclosure
- [ ] Easy to navigate
- [ ] Search-friendly
- [ ] Maintainable structure

---

## Summary

This skill is organized for:

| Goal | How |
|------|-----|
| **Context efficiency** | Progressive disclosure, minimal loading |
| **Maintainability** | Single source of truth, clear responsibilities |
| **Usability** | Easy navigation, quick reference available |
| **Extensibility** | Clear extension points, documented patterns |

The structure ensures CodeBuddy can efficiently use the skill while providing comprehensive support for Flink real-time data warehouse development.

---

**Last Updated**: 2026-04-17  
**Version**: 1.1.0
