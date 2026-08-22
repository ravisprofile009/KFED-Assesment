# KFED-Assesment
Techincal Assesment for Data Engineer

**Part D — Technical Questions **

1.Your pipeline currently runs as a full reload. Describe how you would change it to process only new/changed records incrementally in Databricks (name the specific feature(s) you would use)?

	Ans: Will change the full load to an incremental load to process only new and changed data. Will use Auto Loader to identify new files, checkpointing to track processed files, and Delta Merge to insert new records and update existing records.

2.Which 2–3 Spark/Delta Lake optimization techniques would you apply to this pipeline as data volume grows into the hundreds of millions of rows, and why? 
	
	Ans: I will optimize joins by using broadcast joins for small tables, filter data, and select only required columns as early as possible, and use Delta Optimize to manage small files.  

3.How would you use Unity Catalog to govern access to the customer email column specifically, while still allowing analysts to query the rest of the customers table? 
	
	Ans:I will use Unity Catalog to control access to the customers email column. Analysts can access the other columns in the customer table, while the email column can be restricted or masked. so analysts can work with customer data without exposing sensitive email information 

4.Describe your approach to CI/CD for this pipeline across Dev/Test/Prod using Azure DevOps or Git - what gets tested before a merge is allowed to deploy? 
	
	Ans:I will keep the Databricks notebooks and SQL code in Git and will use Azure DevOps to manage the CI/CD process. When the pull request is created with changes before merging the PR, will run code validation, unit tests, data quality checks, and integration tests. After approval, the changes would be deployed to Test and then Production. 

5.If leadership asked you to add a GenAI-powered natural-language summary of the weekly sales gold table (e.g. via MLflow / an LLM API), where would you insert that step in your architecture, and what guardrail would you add to prevent it from fabricating numbers? 
	
	Ans:I would add the GenAI step after the weekly sales data is prepared and validated in the gold layer. I pass the validated sales metrics to the LLM to generate a simple business summary and make sure LLM only uses the validated gold data and does not generate or calculate its own numbers 


##############################################################################################


**Deliverables**

Approach:

I have used medallion architecture (Bronze, Silver and Gold layer) for this approach and unity catalog. 
Bronze: Raw data was loaded from the source files.  
Silver: Data was cleaned, standardized, deduplicated and validated. Invalid records were separated where required.  
Gold: Fact tables, date dimension and required business calculations were created.  
The notebooks were connected through a Databricks Job and the complete pipeline was executed successfully.

Assumptions:

Valid date values were converted to the standarad ISO YYYY-MM-DD format.  
Invalid dates were separated from valid records.  
Region, category and status values were standardized to common values.  
Quantity must be greater than zero.  
Discount percentage must be between 0 and 1.  
Negative or invalid prices were treated as invalid records.  
The snapshot date used for the required calculations was 15 August 2026.

Deduplication Rule:

Duplicate records were removed from the datasets using the available key columns such as customer_id, product_id, order_id and order_item_id.

Orphan Handling: 

Orders with an unknown customer were identified and removed from the Silver data.  
Order items with an unknown order were identified and removed from the Silver data.  
The affected records were counted before removal.

AI Assistant Usage:
I used an AI assistant to help with code suggestions and troubleshooting during development. The code and logic were reviewed and tested in Databricks before being used.


#################################################################################################


**End-to-End Databricks Job Pipeline**

Created and successfully executed an end-to-end Databricks Job to process the data from raw CSV files through the Gold layer.

The complete pipeline was executed successfully from Part A → Part B → Part C, and the required Gold-layer tables were loaded successfully.

Please find the below screenshot for reference.

<img width="1885" height="852" alt="image" src="https://github.com/user-attachments/assets/4a198d1d-c62e-4495-81b9-b20dcd442fc6" />


################################################################################################


**Unity Catalog Implementation**

I implemented Unity Catalog to organize and manage the data using a centralized catalog and separate schemas for the Bronze, Silver, and Gold layers.

The kfed catalog contains the required schemas and Gold-layer tables, providing a clear structure for data management and access control.

Please find the below screenshot for reference.

<img width="1887" height="858" alt="image" src="https://github.com/user-attachments/assets/fd3d025d-1dc0-4704-823f-b49ecf9b9682" />
