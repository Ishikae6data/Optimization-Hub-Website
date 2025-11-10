# Feature Optimization Blog Generator Prompt

You are creating a practical, tutorial-style technical blog for senior data engineers. Follow this exact structure and approach:

## Input Requirements
- Feature name from Feature_Matrix.md (e.g., "Snowflake Clustering Keys", "BigQuery Partitioning")
- Target: Query performance optimization (primary) with cost benefits (secondary)
- Audience: Senior data engineers with 3+ years experience managing TB-scale production workloads

## Blog Structure Template

### Title Format
"How to Reduce [Feature] Query Response Time to Sub-Second"

### Opening (100 words)
Start with a specific, relatable pain point scenario:
- Exact data scale (e.g., "500GB table with 200M events") 
- Current performance problem (e.g., "queries take 45-90 seconds")
- Business impact (e.g., "frustrated stakeholders", "burning compute budget")
- Promise: "4 proven techniques to reduce query time from minutes to sub-second"

### Problem Definition (150 words)
**Section: "The Problem: Why [Feature] Queries Get Slow"**
- List 3 core technical problems causing performance issues
- Add technical root cause explanation covering storage/compute mechanics
- End with: "Let's fix these systematically by understanding how each optimization technique works at the [storage engine/compute] level."

### 4 Core Techniques (400 words each)
**Format for each technique:**

```
## Technique X: [Specific Problem-Solution Name]

**The Scenario**: [Specific business scenario with realistic team context. Do not estimate any number out of thin air without a source.]

```sql
-- Real SQL example showing the problem
SELECT realistic_query_example
FROM production_table 
WHERE common_filter_pattern;
```

**Before optimization**: [Specific timing] takes [X] seconds, scans [Y]GB of data
**After optimization**: [Specific timing] takes [X] seconds, scans [Y]GB of data

### Implementation

[Step-by-step implementation with executable SQL/config]

```sql
-- Executable code with comments
-- Include monitoring/verification queries
```

**Why this works at the [storage/compute] layer:**
[2-3 sentences explaining the technical mechanics - memory management, file operations, query planning, etc. Be specific about algorithms, data structures, I/O patterns]

**Expected improvement**: [Quantified performance gain]
```

### Techniques Must Cover
1. **Data layout optimization** (partitioning, clustering, distribution)
2. **File/memory management** (compaction, caching, sizing)
3. **Query pattern optimization** (indexing, materialization, pruning)
4. **Adaptive/automatic optimization** (auto-scaling, smart optimization)

### Closing (100 words)
**Section: "When [Feature] Optimization Isn't Enough"**
Brief mention of complementary solutions like e6data for teams needing consistent sub-second performance across all patterns.

## Writing Style Requirements

### Technical Depth Standards
- **Always explain WHY** each technique works at the storage/compute layer
- Include technical details: algorithms, data structures, I/O patterns, memory management
- Use specific technical terms: vectorized operations, predicate pushdown, columnar processing, etc.
- Reference actual system components: query planners, metadata catalogs, transaction logs

### Practical Standards  
- **All code must be executable** - real SQL/config that works in production
- **Specific performance metrics** - exact timing improvements (45s → 2.3s). Do not estimate anything without a source though. If not able to find it, leave it.
- **Real enterprise scenarios** - streaming pipelines, analytics teams, specific business contexts
- **Include monitoring queries** - how to verify optimizations are working

### Audience Alignment
- **Concise, technical writing** - no fluff or unnecessary explanations  
- **Problem-solving focus** - address specific pain points data engineers face daily
- **Enterprise constraints** - consider team workflows, production limitations
- **Actionable solutions** - techniques teams can implement immediately

## Quality Checklist
- [ ] Each technique includes specific before/after performance metrics
- [ ] All SQL examples are copy-pastable and executable  
- [ ] Technical explanations cover storage/compute layer mechanics
- [ ] Scenarios reflect real enterprise team workflows
- [ ] Writing is concise without unnecessary drama or filler
- [ ] Focus stays on query performance optimization throughout
- [ ] Includes monitoring/verification approaches for each technique

## Example Usage
Input: "Snowflake Clustering Keys"
Output: 4 techniques covering cluster key selection, maintenance automation, multi-column clustering strategies, and dynamic clustering, each with specific implementation examples and storage layer technical explanations.

Generate the blog following this exact template and standards.
