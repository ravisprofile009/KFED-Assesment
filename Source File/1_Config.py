# Databricks notebook source
# Configure OAuth authentication to securely access the ADLS Gen2 storage account
# Azure Key Vault integration is not implemented as this is a personal environment Service Principal, Client ID, and Tenant ID are used directly.
service_credential = "**************"
spark.conf.set("fs.azure.account.auth.type.kfedstorageaccount.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.kfedstorageaccount.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.kfedstorageaccount.dfs.core.windows.net", "******************")
spark.conf.set("fs.azure.account.oauth2.client.secret.kfedstorageaccount.dfs.core.windows.net", service_credential)
spark.conf.set("fs.azure.account.oauth2.client.endpoint.kfedstorageaccount.dfs.core.windows.net", "https://login.microsoftonline.com/********/oauth2/token")
