# Databricks notebook source
# Configure OAuth authentication to securely access the ADLS Gen2 storage account
# Azure Key Vault integration is not implemented as this is a personal environment Service Principal, Client ID, and Tenant ID are used directly.
service_credential = "~Yp8Q~eNFlnsIRtDkzx8PBt41GG-dAE-.oP1abDE"
spark.conf.set("fs.azure.account.auth.type.kfedstorageaccount.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.kfedstorageaccount.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.kfedstorageaccount.dfs.core.windows.net", "53b48c90-b4e5-4e1a-b90f-71dbc5d840f8")
spark.conf.set("fs.azure.account.oauth2.client.secret.kfedstorageaccount.dfs.core.windows.net", service_credential)
spark.conf.set("fs.azure.account.oauth2.client.endpoint.kfedstorageaccount.dfs.core.windows.net", "https://login.microsoftonline.com/fe347a3a-f82f-423e-8e5e-7ba81629922e/oauth2/token")