import os

from dotenv import load_dotenv
from sf_ingestion import SalesForceIngestion

if __name__ == "__main__":
    load_dotenv()
    sf = SalesForceIngestion(
        token_url=os.environ["SALESFORCE_TOKEN_URL"],
        client_id=os.environ["SALESFORCE_CLIENT_ID"],
        client_secret=os.environ["SALESFORCE_CLIENT_SECRET"],
        api_version=os.environ["API_VERSION"],
    )

    sf.authenticate()
    output = sf.get_source_schema("Account")
    table = "Account"
    selected_columns = [
        "Id",
        "Name",
        "WMS_Owner_Code__c",
        "ERP_Account_Number__c",
    ]
    result = sf.extract_batches(
        table="Account",
        selected_columns=[
            "Id",
            "Name",
            "WMS_Owner_Code__c",
            "ERP_Account_Number__c",
        ],
    )

print("Total records:", result["totalSize"])
print("Page records:", len(result["records"]))
print("Done:", result["done"])
print("Next page:", result.get("nextRecordsUrl"))
print("First record:", result["records"][:6])
