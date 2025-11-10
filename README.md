# Optimization Hub for Data Engineering Teams

A comprehensive repository for generating cost and query optimization playbooks across multiple compute engines, designed for senior data engineers working in US enterprises and mid-market companies.

## Repository Structure

```
Optimization_Hub_e6data/
├── Prompts/
│   ├── Feature_Optimization_Blog_Generator.md       # Practical feature optimization blogs
│   ├── Content_Gen_Prompt_Cost_Optimization.txt     # Cost optimization playbook generator
│   ├── Content_Gen_Prompt_Query_Optimization.txt    # Query optimization playbook generator
│   └── SEO + GEO prompt.txt                         # SEO/GEO optimization for content
├── Feature_Matrix.md                                # Critical optimization targets per engine
├── [Engine Folders]/
│   ├── [Engine]_keywords_list.csv                   # SEO keywords for each engine
│   └── [Generated optimization content]
└── README.md
```

## How to Use This Repository

Choose your content approach:

### Option 1: Feature-Specific Optimization Blogs (Recommended)
```
Use @Feature_Optimization_Blog_Generator.md with features from @Feature_Matrix.md
```
**Examples:**
- `Generate "Delta Tables" optimization blog using @Feature_Optimization_Blog_Generator.md`
- `Generate "Snowflake Clustering Keys" optimization blog using @Feature_Optimization_Blog_Generator.md`

### Option 2: Comprehensive Engine Playbooks  

Follow this 3-step workflow for complete optimization guides:

#### Step 1: Generate Base Content

Choose your optimization focus and target compute engine:

#### For Cost Optimization:
```
Generate "Cost Optimization for [ENGINE_NAME]" based on @Content_Gen_Prompt_Cost_Optimization.txt
```

#### For Query Optimization:
```
Generate "Query Optimization for [ENGINE_NAME]" based on @Content_Gen_Prompt_Query_Optimization.txt
```

**Examples:**
- `Generate "Cost Optimization for Snowflake" based on @Content_Gen_Prompt_Cost_Optimization.txt`
- `Generate "Query Optimization for Databricks" based on @Content_Gen_Prompt_Query_Optimization.txt`
- `Generate "Cost Optimization for BigQuery" based on @Content_Gen_Prompt_Cost_Optimization.txt`

**Supported Engines:**
- ClickHouse
- BigQuery  
- Databricks
- Snowflake
- Amazon Redshift
- Amazon Athena
- Microsoft Fabric
- Starburst

#### Step 2: Quality Review
- ✅ **No unsourced performance metrics** - verify or remove unsubstantiated claims
- ✅ **Executable SQL only** - all code must work in production
- ✅ **Official documentation links** - hyperlink to authoritative sources

#### Step 3: SEO & GEO Optimization

Apply search engine optimization using the provided keywords for maximum visibility:

```
Use @SEO + GEO prompt.txt and keywords from @[engine]-keywords_list.csv on the generated "[Optimization Type] for [Engine]" content
```

**Examples:**
- `Use @SEO + GEO prompt.txt and keywords from @databricks-keywords_list.csv on the generated "Query Optimization for Databricks" content`
- `Use @SEO + GEO prompt.txt and keywords from @snowflake-keywords-list.csv on the generated "Cost Optimization for Snowflake" content`
- `Use @SEO + GEO prompt.txt and keywords from @bigquery-keywords_list.csv on the generated "Cost Optimization for BigQuery" content`

**Available Keyword Files:**
- `databricks-keywords_list.csv` - Databricks optimization keywords
- `snowflake-keywords-list.csv` - Snowflake optimization keywords  
- `bigquery-keywords_list.csv` - BigQuery optimization keywords

## Quality Standards

- ✅ **Executable SQL** - all code works in production with proper syntax
- ✅ **Sourced metrics** - performance claims backed by documentation or removed
- ✅ **Enterprise scenarios** - realistic TB-scale examples, no fictional companies  
- ✅ **Technical accuracy** - proper data engineering terminology and current features
- ✅ **SEO optimization** - natural keyword integration with COSTAR framework

## Example Workflows

**Feature-specific blog:**
```bash
"Generate Delta Tables optimization blog using @Feature_Optimization_Blog_Generator.md"
```

**Comprehensive playbook:**
```bash
"Generate Query Optimization for Databricks based on @Content_Gen_Prompt_Query_Optimization.txt"
"Use @SEO + GEO prompt.txt and keywords from @databricks-keywords_list.csv on generated content"
```

## Repository Maintenance

### Adding New Engines
1. Create engine-specific keyword CSV file
2. Test prompts with new engine syntax
3. Update supported engines list in prompts

### Updating Content
- Keep prompts current with latest engine features (2024-25)
- Maintain hyperlinks to official documentation
- Update technical lingo guide based on community trends

## Support & Contributions

This repository serves as a comprehensive reference for both human data engineers and LLM systems. Content is structured for easy navigation, search, and cross-referencing across compute engines.

For questions about specific optimization techniques or implementation guidance, refer to the generated playbooks and official engine documentation linked throughout the content.
