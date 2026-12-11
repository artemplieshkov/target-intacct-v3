"""IntacctV3 target sink class, which handles writing streams."""


import re

from singer_sdk.exceptions import FatalAPIError

from target_intacct_v3.client import IntacctSink
from target_intacct_v3.util import *

from datetime import datetime

class Suppliers(IntacctSink):
    """IntacctV3 target sink class."""

    name = "Suppliers"
    # Intacct's separator for multi-pick-list custom field values
    MULTI_PICK_SEPARATOR = "#~#"
    DEFAULT_CONTACT_CATEGORY = "Contact"

    def get_term_name(self, term_name):
        """Return Intacct's own spelling of an AP term, or None (with a warning) if it doesn't exist there."""
        if not term_name:
            return None
        term = self.get_payment_terms().get(str(term_name).strip().lower())
        if not term:
            self.logger.warning(
                f"Payment term '{term_name}' not found in Intacct AP terms - sending vendor without TERMNAME"
            )
        return term

    @staticmethod
    def as_list(value):
        # list fields may arrive as JSON/repr strings, or as NaN/None when a row has no value
        value = parse_objs(value)
        return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []

    def map_custom_fields(self, custom_fields):
        mapped = {}
        for cf in self.as_list(custom_fields):
            name = cf.get("name")
            value = cf.get("value")
            if isinstance(value, list):
                value = self.MULTI_PICK_SEPARATOR.join(str(v) for v in value if v not in (None, ""))
            if not name or value in (None, ""):
                continue
            mapped[name] = value
        return mapped

    def map_contacts(self, contacts):
        mapped = []
        for contact in self.as_list(contacts):
            contact = {
                "name": contact.get("name"),
                "email": contact.get("email"),
                "phone": contact.get("phone"),
                "category": contact.get("category"),
            }
            if contact["name"] or contact["email"] or contact["phone"]:
                mapped.append(contact)
        return mapped

    def get_vendor_key(self, vendor):
        """Stable vendor identifier used to keep the vendor's contact names unique in Intacct."""
        if vendor.get("VENDORID"):
            return vendor["VENDORID"]
        recordno = vendor.get("RECORDNO")
        if recordno and IntacctSink.vendors_recordno:
            try:
                recordno = str(int(float(recordno)))
            except (TypeError, ValueError):
                recordno = str(recordno)
            if IntacctSink.vendors_recordno.get(recordno):
                return IntacctSink.vendors_recordno[recordno]
        return vendor.get("NAME")

    def upsert_contacts(self, contacts, vendor):
        """Create/update a CONTACT per vendor contact and return [(category, CONTACTNAME)] that exist in Intacct.

        Intacct contacts are standalone records referenced by a company-wide unique CONTACTNAME,
        so the vendor key is appended to keep same-named people of different vendors apart.
        """
        vendor_key = self.get_vendor_key(vendor)
        existing_contacts = self.get_contacts()
        upserted = []
        used_names = set()

        for contact in contacts:
            print_as = contact["name"] or contact["email"] or contact["phone"]
            contact_name = f"{print_as} ({vendor_key})"
            if contact_name in used_names:
                # two contacts with the same name on one vendor - tell them apart by email/phone
                contact_name = f"{print_as} {contact['email'] or contact['phone']} ({vendor_key})"
            used_names.add(contact_name)

            payload = clean_convert({
                "CONTACTNAME": contact_name,
                "PRINTAS": print_as,
                "COMPANYNAME": vendor.get("NAME"),
                "EMAIL1": contact["email"],
                "PHONE1": contact["phone"],
            })
            action = "update" if contact_name in existing_contacts else "create"
            try:
                response = self.request_api("POST", request_data={action: {"CONTACT": payload}})
            except FatalAPIError as e:
                self.logger.error(f"Failed to {action} contact '{contact_name}', skipping it: {e}")
                continue

            if action == "create":
                recordno = (response.get("data", {}).get("contact") or {}).get("RECORDNO")
                existing_contacts[contact_name] = recordno
            upserted.append((contact["category"] or self.DEFAULT_CONTACT_CATEGORY, contact_name))

        return upserted

    def preprocess_record(self, record: dict, context: dict) -> dict:
        try:
            # get list of vendors
            self.get_vendors()

            # map record
            addresses = parse_objs(record.get("addresses"))
            address = addresses[0] if addresses else {}

            phone_numbers = parse_objs(record.get("phoneNumbers"))
            phone = phone_numbers[0] if phone_numbers else {}

            payload = {
                "VENDORID": record.get("vendorNumber"),
                "NAME": record.get("vendorName"),
                "CURRENCY": record.get("currency"),
                "COMMENTS": record.get("note"),
                "TAXID": record.get("taxNumber"),
                "TERMNAME": self.get_term_name(record.get("paymentTerm")),
                "DISPLAYCONTACT": {
                    # PHONE1 is a DISPLAYCONTACT field, Intacct has no top-level VENDOR.PHONE1
                    "PHONE1": phone.get("number"),
                    "MAILADDRESS": {
                        "ADDRESS1": address.get("line1"),
                        "ADDRESS2": address.get("line2"),
                        "CITY": address.get("city"),
                        "STATE": address.get("state"),
                        "ZIP": address.get("postalCode"),
                        "COUNTRY": address.get("country"),
                    }
                },
            }

            # custom fields are sent as top-level VENDOR fields named by their Intacct field ID
            for name, value in self.map_custom_fields(record.get("customFields")).items():
                if name in payload:
                    self.logger.warning(f"Skipping custom field '{name}' - it clashes with a standard VENDOR field")
                    continue
                payload[name] = value

            if record.get("id"):
                payload["RECORDNO"] = record["id"]

            else:
                doc_seq_enabled = self.config.get("document_sequencing_enabled", False)
                
                # check for duplicates
                vendor_id = payload.get(
                    "VENDORID"
                )  # VENDORID is required if company does not use document sequencing
                if vendor_id and re.match("^[A-Za-z0-9- ]*$", vendor_id):
                    if len(vendor_id) > 20:
                        self.logger.info(f"Truncating VENDORID due to size limit (>20 characters): {vendor_id}")
                    payload["VENDORID"] = vendor_id[
                        :20
                    ]  # Intact size limit on VENDORID (20 characters)
                    
                else:
                    if doc_seq_enabled:
                        vendor_name_count_on_intacct = list(IntacctSink.vendors_by_id.values()).count(payload["NAME"])
                        if vendor_name_count_on_intacct == 1:
                            payload["VENDORID"] = IntacctSink.vendors.get(payload["NAME"])
                        elif vendor_name_count_on_intacct > 1:
                            return {
                                "error": f"Skipping vendor with VENDORID: {vendor_id} and NAME: {payload['NAME']} because multiple vendors with the same NAME exist and cannot be deduplicated."
                            }
                    else:
                        return {
                            "error": f"Skipping vendor because VENDORID is either missing or has unsupported chars. Only letters, numbers and dashes accepted."
                        }
            payload = clean_convert(payload)
            # an empty MAILADDRESS/DISPLAYCONTACT on update could blank what Intacct already has
            display_contact = payload.get("DISPLAYCONTACT", {})
            if not display_contact.get("MAILADDRESS"):
                display_contact.pop("MAILADDRESS", None)
            if not display_contact and payload.get("RECORDNO"):
                payload.pop("DISPLAYCONTACT", None)
            # contacts are separate Intacct records - created in upsert_record, then linked to the vendor
            return {
                "VENDOR": payload,
                "contacts": self.map_contacts(record.get("contacts")),
                "attachments": record.get("attachments"),
                # a vendor created inside an entity can only be updated from that entity's session
                "entity_id": record.get("entityId"),
            }
        except Exception as e:
            return {"error": e.__repr__()}

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        entity_id = record.pop("entity_id", None) if record else None
        with self.in_entity(entity_id):
            return self.upsert_vendor(record, context)

    def upsert_vendor(self, record: dict, context: dict) -> None:
        state_updates = dict()
        if record.get("error"):
            raise Exception(record["error"])
        if record:
            contacts = record.pop("contacts", None)
            attachments = record.pop("attachments", None)
            if contacts:
                linked_contacts = self.upsert_contacts(contacts, record["VENDOR"])
                if linked_contacts:
                    # first contact becomes the vendor's primary contact; the list is append-only on
                    # Intacct's side (existing entries are kept, duplicates skipped)
                    record["VENDOR"]["CONTACTINFO"] = {"CONTACTNAME": linked_contacts[0][1]}
                    record["VENDOR"]["CONTACT_LIST_INFO"] = [
                        {"CATEGORYNAME": category, "CONTACT": {"NAME": contact_name}}
                        for category, contact_name in linked_contacts
                    ]

            vendor_recordno = record.get("VENDOR", {}).get("RECORDNO")
            vendor_id = record.get("VENDOR", {}).get("VENDORID")
            if vendor_recordno or \
                (vendor_id and IntacctSink.vendors_by_id is not None and vendor_id in IntacctSink.vendors_by_id):
                action = "update"
                state_updates["is_updated"] = True
            else:
                action = "create"

            supdoc_id = self.post_vendor_attachments(attachments, record["VENDOR"])

            try:
                response = self.request_api("POST", request_data={action: record})
            except Exception as e:
                if supdoc_id and action == "create":
                    try:
                        self.logger.info(f"Deleting attachments for failed vendor creation (SUPDOCID {supdoc_id})...")
                        self.request_api("POST", request_data={"delete_supdoc": {"@key": supdoc_id}})
                    except Exception as delete_error:
                        self.logger.error(f"Failed to delete attachments with SUPDOCID {supdoc_id}: {delete_error}")
                raise
            id = response["data"]["vendor"]["RECORDNO"]
            state_updates = self.get_record_url("VENDOR", id, state_updates)
            return id, True, state_updates

    def post_vendor_attachments(self, attachments, vendor):
        """Upload the vendor's attachments into a supdoc keyed by VENDORID and link it to the vendor.

        Attachments are only ever added - a file removed in the source stays in Intacct, since
        Intacct can't remove a single file from a supdoc. A failed upload is logged and the vendor
        is still sent without it.
        """
        if not attachments or (isinstance(attachments, float) and attachments != attachments):
            return None

        vendor_id = vendor.get("VENDORID")
        recordno = vendor.get("RECORDNO")
        if recordno and IntacctSink.vendors_recordno:
            try:
                recordno = str(int(float(recordno)))
            except (TypeError, ValueError):
                recordno = str(recordno)
            vendor_id = IntacctSink.vendors_recordno.get(recordno) or vendor_id
        if not vendor_id:
            self.logger.error("No VENDORID found for the vendor. Skipping sending attachments as no pk was found to create the folder and/or supdoc.")
            return None

        try:
            supdoc_id = self.post_attachments(attachments, vendor_id)
        except Exception as e:
            self.logger.error(f"Failed to post attachments for VENDORID {vendor_id}, sending the vendor without them: {e}")
            return None
        if supdoc_id:
            vendor["SUPDOCID"] = supdoc_id
        return supdoc_id


class APAdjustments(IntacctSink):
    """IntacctV3 target sink class."""

    name = "APAdjustment"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        if record.get("entityError"):
            return {"error": record["entityError"]}
        try:
            payload = {
                "vendorid": record.get("vendorId"),
                "datecreated": {
                    "year": record.get("transactionDate", "").split("-")[0],
                    "month": record.get("transactionDate", "").split("-")[1],
                    "day": record.get("transactionDate", "").split("-")[2],
                },
                "adjustmentno": record.get("adjustmentNumber"),
                "action": "Draft"
                if record.get("status", "").lower() == "draft"
                else "Submit",
                "billno": record.get("billNumber"),
                "description": record.get("description"),
                "currency": record.get("currency"),
                "exchratetype": "Intacct Daily Rate",
                "apadjustmentitems": {"lineitem": []},
            }

            self.get_vendors()
            if (
                payload.get("vendorname")
                and payload.get("vendorid") not in IntacctSink.vendors.values()
            ):
                payload["vendorid"] = IntacctSink.vendors.get(payload["vendorname"])

            lines = parse_objs(record.get("lineItems", []))
            for line in lines:
                item = {
                    "accountlabel": line.get("accountName"),
                    "glaccountno": line.get(
                        "accountNumber",
                    ),
                    "amount": line.get("amount"),
                    "memo": line.get("memo"),
                    "locationname": line.get("locationName"),
                    "locationid": line.get("locationId"),
                    "departmentname": line.get("departmentName"),
                    "departmentid": line.get("departmentId"),
                    "projectname": line.get("projectName"),
                    "projectid": line.get("projectId"),
                    "vendorname": line.get("vendorName"),
                    "vendorid": line.get("vendorId"),
                    "classname": line.get("className"),
                    "classid": line.get("classId"),
                }

                accountlabel = item.pop("accountlabel", None)
                if accountlabel and not item.get("glaccountno"):
                    self.get_accounts()
                    item["glaccountno"] = IntacctSink.accounts.get(item["accountlabel"])

                vendorname = item.pop("vendorname", None)
                if vendorname and not item.get("vendorid"):
                    self.get_vendors()
                    try:
                        item["vendorid"] = IntacctSink.vendors[item["vendorname"]]
                    except:
                        raise Exception(
                            f"ERROR: vendorname {item['vendorname']} not found for this account."
                        )

                projectname = item.pop("projectname", None)
                if projectname and not item.get("projectid"):
                    self.get_projects()
                    try:
                        item["projectid"] = IntacctSink.projects[item["projectname"]]
                    except:
                        raise Exception(
                            f"ERROR: projectname {item['projectname']} not found for this account."
                        )

                locationname = item.pop("locationname", None)
                if locationname and not item.get("locationid"):
                    self.get_locations()
                    try:
                        item["locationid"] = IntacctSink.locations[item["locationname"]]
                    except:
                        raise Exception(
                            f"ERROR: locationname {item['locationname']} not found for this account."
                        )

                classname = item.pop("classname", None)
                if classname and not item.get("classid"):
                    self.get_classes()
                    try:
                        item["classid"] = IntacctSink.classes[item["classname"]]
                    except:
                        raise Exception(
                            f"ERROR: classname {item['classname']} not found for this account."
                        )

                departmentname = item.pop("departmentname", None)
                if departmentname and not item.get("departmentid"):
                    self.get_departments()
                    try:
                        item["departmentid"] = IntacctSink.departments[
                            item["departmentname"]
                        ]
                    except:
                        raise Exception(
                            f"ERROR: departmentname {item['departmentname']} not found for this account."
                        )

                payload["apadjustmentitems"]["lineitem"].append(item)

            payload = clean_convert(payload)
            payload["entity_id"] = record.get("entityId")
            return payload
        except Exception as e:
            return {"error": e.__repr__()}

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        state_updates = dict()
        if record.get("error"):
            raise Exception(record["error"])
        entity_id = record.pop("entity_id", None)
        if record:
            with self.in_entity(entity_id):
                response = self.request_api(
                    "POST", request_data={"create_apadjustment": record}
                )
                id = response["key"]

                state_updates = self.get_record_url("APADJUSTMENT", id, state_updates)
            return id, True, state_updates


class JournalEntries(IntacctSink):
    """IntacctV3 target sink class."""

    name = "JournalEntries"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        try:
            payload = {
                "JOURNAL": record.get("type"),
                "BATCH_TITLE": record.get("type"),
                "BATCH_DATE": record.get("transactionDate", "").split("T")[0],
                "BASELOCATION_NO": record.get("sourceEntityId"),
                "ENTRIES": {"GLENTRY": []},
            }

            lines = parse_objs(record.get("lines"))

            for je in lines:
                item = {
                    "ACCOUNTNO": je.get("accountNumber"),
                    "DESCRIPTION": je.get("description"),
                    "TRX_AMOUNT": je.get("amount"),
                    "TR_TYPE": 1
                    if je.get("postingType", "").lower() == "debit"
                    else -1,
                    "DEPARTMENT": je.get("departmentId"),
                    "ACCOUNTID": je.get("accountId"),
                    "CLASSID": je.get("classId"),
                    "CUSTOMERID": je.get("customerId"),
                    "VENDORID": je.get("vendorId"),
                    "LOCATION": je.get("locationId"),
                }

                self.get_accounts()
                accountname = je.get("ACCOUNTNAME", None)
                if (
                    accountname
                    and item.get("ACCOUNTNO") not in IntacctSink.accounts.values()
                ):
                    try:
                        item["ACCOUNTNO"] = IntacctSink.accounts.get(
                            item["ACCOUNTNAME"]
                        )
                    except:
                        return {
                            "error": f"ACCOUNTNO '{item.get('ACCOUNTNO')}' and ACCOUNTNAME '{accountname}' were not found or invalid for this account. \n Intacct Requires an ACCOUNTNO associated with each line item"
                        }

                departmentname = je.get("departmentName", je.get("department", None))
                if departmentname and not item.get("DEPARTMENT"):
                    self.get_departments()
                    item["DEPARTMENT"] = IntacctSink.departments.get(departmentname)

                locationname = je.get("locationName")
                if locationname and not item.get("LOCATION"):
                    self.get_locations()
                    item["LOCATION"] = IntacctSink.locations.get(locationname)

                classname = je.get("className")
                if classname and not item.get("CLASSID"):
                    self.get_classes()
                    item["CLASSID"] = IntacctSink.classes.get(classname)

                customername = je.get("customerName")
                if customername and not item.get("CUSTOMERID"):
                    self.get_customers()
                    item["CUSTOMERID"] = IntacctSink.customers.get(customername)

                vendorname = je.get("vendorName")
                if vendorname and not item.get("VENDORID"):
                    self.get_vendors()
                    item["VENDORID"] = IntacctSink.vendors.get(vendorname)

                payload["ENTRIES"]["GLENTRY"].append(item)

            payload = clean_convert(payload)
            return {"GLBATCH": payload}
        except Exception as e:
            return {"error": e.__repr__()}

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        state_updates = dict()
        if record.get("error"):
            raise Exception(record["error"])
        if record:
            response = self.request_api("POST", request_data={"create": record})
            id = response["data"]["glbatch"]["RECORDNO"]

            state_updates = self.get_record_url("GLBATCH", id, state_updates)
            return id, True, state_updates


class Bills(IntacctSink):
    """IntacctV3 target sink class."""

    name = "Bills"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        try:
            # Map bill
            payload = {
                "ACTION": "Draft"
                if record.get("status", "").lower() == "draft"
                else None,
                "WHENDUE": record.get("dueDate"),
                "BASECURR": record.get("currency"),
                "RECPAYMENTDATE": record.get("paidDate"),
                "WHENCREATED": record.get("createdAt", "").split("T")[0],
                "WHENPOSTED": record.get("issueDate"),
                "APBILLITEMS": {"APBILLITEM": []},
                "VENDORID": record.get("vendorId"),
                "RECORDID": record.get("invoiceNumber"),
                "LOCATIONID": record.get("locationId"),
            }

            # look for vendorName, vendorNumber and vendorId
            vendorname = record.get("vendorName")
            if vendorname and not payload.get("VENDORID"):
                self.get_vendors()
                try:
                    payload["VENDORID"] = IntacctSink.vendors[vendorname]
                except:
                    return {
                        "error": f"ERROR: Vendor {vendorname} does not exist. Did you mean any of these: {list(IntacctSink.vendors.keys())}?"
                    }

            vendor_number = record.get("vendorNum")
            if not payload.get("VENDORID") and vendor_number:
                self.get_vendors()
                if vendor_number in IntacctSink.vendors.values():
                    payload["VENDORID"] = vendor_number
                else:
                    return {
                        "error": f"ERROR: VENDORID {vendor_number} not found for this account."
                    }

            # VENDORID is required for non-draft bills
            if payload.get("ACTION") != "Draft" and not payload.get("VENDORID"):
                return {
                    "error": f"Vendor data couldn't be found by vendorName: {vendorname} or vendorNumber: {vendor_number}. VendorID is required for non-draft bills."
                }

            # validate RECORDID
            if payload.get("RECORDID"):
                invalid_chars = r"[\"\'&<>#?]"  # characters not allowed for RECORDID [&, <, >, #, ?]
                is_id_valid = not bool(re.search(invalid_chars, (payload.get("RECORDID"))))

                if not is_id_valid:
                    raise Exception(
                        f"RECORDID '{payload.get('RECORDID')}' contains one or more invalid characters '&,<,>,#,?'. Please provide a RECORDID that does not include these characters."
                    )

            # check if bill exists matching RECORDID and VENDORID
            if payload.get("RECORDID"):
                existing_bill = self.get_records(
                    "APBILL",
                    fields=["RECORDNO"],
                    filter={
                        "filter": {
                            "and": {
                                "equalto": [
                                    {
                                        "field": "RECORDID",
                                        "value": payload.get("RECORDID"),
                                    },
                                    {
                                        "field": "VENDORID",
                                        "value": payload.get("VENDORID", ""),
                                    }
                                ]
                            }
                        }
                    },
                )
                if existing_bill:
                    payload["RECORDNO"] = existing_bill[0].get("RECORDNO")

            # include locationid at header level
            locationname = record.get("location")
            if locationname and not payload.get("LOCATIONID"):
                self.get_locations()
                try:
                    payload["LOCATIONID"] = IntacctSink.locations[locationname]
                except:
                    return {
                        "error": f"ERROR: Location '{locationname}' does not exist. Did you mean any of these: {list(IntacctSink.locations.keys())}?"
                    }

            lines = parse_objs(record.get("lineItems", "[]"))
            expenses = parse_objs(record.get("expenses", "[]"))

            for line in lines + expenses:
                item = {
                    "PROJECTID": line.get("projectId"),
                    "TRX_AMOUNT": line.get("totalPrice", line.get("amount")),
                    "ACCOUNTNAME": line.get("accountName"),
                    "ENTRYDESCRIPTION": line.get("description"),
                    "LOCATIONID": line.get("locationId") or payload.get("LOCATIONID"),  # same as header level by default
                    "CLASSID": line.get("classId"),
                    "ACCOUNTNO": line.get("accountNumber"),
                    "VENDORID": line.get("vendorId"),
                }

                if line.get("vendorName") and not item.get("VENDORID"):
                    self.get_vendors()
                    item["VENDORID"] = IntacctSink.vendors[line["vendorName"]]

                class_name = line.get("className")
                if class_name and not item.get("CLASSID"):
                    self.get_classes()
                    try:
                        item["CLASSID"] = IntacctSink.classes[class_name]
                    except:
                        self.logger.info(
                            f"Skipping class due Class {class_name} does not exist. Did you mean any of these: {list(IntacctSink.classes.keys())}?"
                        )

                self.get_accounts()
                account_id = line.get("accountId")
                account_name = line.get("accountName")
                account_number = line.get("accountNumber")
                
                if account_id:
                    try:
                        item["ACCOUNTNO"] = self.get_account_no_by_account_id(account_id)
                    except Exception:
                        self.logger.warning(f"ACCOUNTNO lookup by ID '{account_id}' failed, falling back to name lookup")

                if not item.get("ACCOUNTNO") and account_number and account_number in IntacctSink.accounts.values():
                    item["ACCOUNTNO"] = account_number

                if not item.get("ACCOUNTNO") and account_name and account_name in IntacctSink.accounts:
                    item["ACCOUNTNO"] = IntacctSink.accounts.get(account_name)

                if not item.get("ACCOUNTNO"):
                    return {
                        "error": f"ERROR: ACCOUNTNAME or ACCOUNTNO not found for this tenant in item {item}. \n Intaccts Requires an ACCOUNTNO associated with each line item"
                    }

                # departmentid is optional
                department = line.get("department")
                department_name = line.get("departmentName")
                if department or department_name:
                    self.get_departments()
                    item["DEPARTMENTID"] = IntacctSink.departments.get(
                        department
                    ) or IntacctSink.departments.get(department_name)
                payload["APBILLITEMS"]["APBILLITEM"].append(item)

                # get employee id
                if line.get("employeeId"):
                    item["EMPLOYEEID"] = self.get_employee_id_by_recordno(line["employeeId"])

            # send payload and attachments
            payload = clean_convert(payload)
            return {
                "payload": {"APBILL": payload},
                "attachments": record.get("attachments"),
            }
        except Exception as e:
            return {"error": e.__repr__()}

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        state_updates = {}
        if not record:
            raise Exception("Received an empty record, skipping.")

        if "error" in record:
            raise Exception(f"Record error: {record['error']}")

        payload, attachments = record.values()
        record_id = payload.get("APBILL",{}).get("RECORDID","")
        # post/update attachments if exist
        supdoc_id = None
        if attachments:
            if not record_id:
                self.logger.error("No RECORDID found in the payload. Skipping sending attachments as no pk was found to create the folder and/or supdoc.")
            try:
                supdoc_id = self.post_attachments(attachments, record_id, payload["APBILL"].get("VENDORID"))
                payload["APBILL"]["SUPDOCID"] = supdoc_id
            except Exception as e:
                self.logger.error(f"Failed to post attachments for RECORDID {record_id}: {e}")
                raise

        # post/update bill
        try:
            # post/update bill
            action = "update" if payload["APBILL"].get("RECORDNO") else "create"
            response = self.request_api("POST", request_data={action: payload})
            bill_id = response["data"]["apbill"]["RECORDNO"]

            state_updates = self.get_record_url("APBILL", bill_id, state_updates)

            self.logger.info(f"Successfully {action}d bill with RECORDNO {bill_id}")
            return bill_id, True, state_updates
        except Exception as e:
            self.logger.error(f"Failed to {action} bill with RECORDID {record_id}: {e}")

            # if bill is new and attachments were sent delete the sent attachments
            if supdoc_id and action == "create":
                try:
                    self.logger.info(
                        f"Deleting attachments for failed bill creation with RECORDID {record_id}..."
                    )
                    self.request_api("POST", request_data={"delete_supdoc": {"@key": supdoc_id}})
                except Exception as delete_error:
                    self.logger.error(f"Failed to delete attachments with SUPDOCID {supdoc_id}: {delete_error}")
            raise Exception(f"Failed to {action} bill: {e}")


class PurchaseInvoices(IntacctSink):
    """IntacctV3 target sink class."""

    name = "PurchaseInvoices"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        if record.get("entityError"):
            return {"error": record["entityError"]}
        bill_state = None
        try:
            # Map bill
            payload = {
                "ACTION": "Draft"
                if record.get("status", "").lower() == "draft"
                else None,
                "WHENDUE": record.get("dueDate"),
                "BASECURR": record.get("currency"),
                "RECPAYMENTDATE": record.get("paidDate"),
                "WHENCREATED": record.get("createdAt", "").split("T")[0],
                "WHENPOSTED": record.get("issueDate"),
                "VENDORID": record.get("supplierCode", record.get("supplierNumber")),
                "RECORDID": record.get("invoiceNumber"),
                "LOCATIONID": record.get("locationId"),
                "DOCNUMBER": record.get("number"),
                "DESCRIPTION": record.get("description"),
                "RECORDNO": record.get("id"),
            }

            if record.get("supplierId"):
                self.get_vendors()
                supplier_recordno = str(record.get("supplierId"))
                vendor_id = IntacctSink.vendors_recordno.get(supplier_recordno)
                if not vendor_id:
                    return {
                        "error": f"ERROR: Vendor with RECORDNO '{supplier_recordno}' does not exist."
                    }
                payload["VENDORID"] = vendor_id

            # look for vendorName, vendorNumber and vendorId
            vendorname = record.get("supplierName")
            if vendorname and not payload.get("VENDORID"):
                self.get_vendors()
                try:
                    payload["VENDORID"] = IntacctSink.vendors[vendorname]
                except:
                    return {
                        "error": f"ERROR: Vendor {vendorname} does not exist. Did you mean any of these: {list(IntacctSink.vendors.keys())}?"
                    }

            vendor_number = record.get("vendorNum")
            if not payload.get("VENDORID") and vendor_number:
                self.get_vendors()
                if vendor_number in IntacctSink.vendors.values():
                    payload["VENDORID"] = vendor_number
                else:
                    return {
                        "error": f"ERROR: VENDORID {vendor_number} not found for this account."
                    }
            
            if payload.get("ACTION") != "Draft" and not payload.get("VENDORID"):
                return {
                    "error":f"Vendor data couldn't be found by vendorName: {vendorname} or vendorNumber: {vendor_number}. VendorID is required for non-draft bills."
                }

            if payload.get("RECORDID"):
                # validate RECORDID
                invalid_chars = r"[\"\'&<>#?]"  # characters not allowed for RECORDID [&, <, >, #, ?]
                is_id_valid = not bool(re.search(invalid_chars, payload.get("RECORDID")))

                if not is_id_valid:
                    raise Exception(
                        f"RECORDID '{payload.get('RECORDID')}' contains one or more invalid characters '&,<,>,#,?'. Please provide a RECORDID that does not include these characters."
                    )

            if not payload.get("RECORDNO"):
                # check if bill exists matching RECORDID and VENDORID
                existing_bill = self.get_records(
                    "APBILL",
                    fields=["RECORDNO", "STATE"],
                    filter={
                        "filter": {
                            "and": {
                                "equalto": [
                                    {
                                        "field": "RECORDID",
                                        "value": payload.get("RECORDID"),
                                    },
                                    {
                                        "field": "VENDORID",
                                        "value": payload.get("VENDORID", ""),
                                    }
                                ]
                            }
                        }
                    },
                )
                if existing_bill:
                    payload["RECORDNO"] = existing_bill[0].get("RECORDNO")
                    bill_state = existing_bill[0].get("STATE")
            else:
                existing_bill = self.get_records(
                    "APBILL",
                    fields=["RECORDNO", "STATE"],
                    filter={
                        "filter": {
                            "equalto": {"field": "RECORDNO", "value": payload.get("RECORDNO")}
                        }
                    },
                )

                if not existing_bill:
                    return {    
                        "error": f"ERROR: Purchase invoice with RECORDNO '{payload.get('RECORDNO')}' does not exist."
                    }
                bill_state = existing_bill[0].get("STATE")

            # include locationid at header level
            address = parse_objs(record.get("addresses", "[]"))
            address_location = address[0].get("name") if address else None
            locationname = record.get("location") or address_location
            if locationname and not payload.get("LOCATIONID"):
                self.get_locations()
                try:
                    payload["LOCATIONID"] = IntacctSink.locations[locationname]
                except:
                    return {
                        "error": f"ERROR: Location '{locationname}' does not exist. Did you mean any of these: {list(IntacctSink.locations.keys())}?"
                    }
                    
            if bill_state == "Paid":
                self.logger.info("Bill is already paid. Skipping the line items.")
            else:
                bill_items = []
                lines = parse_objs(record.get("lineItems", "[]"))
                for line in lines:
                    item = {
                        "PROJECTID": line.get("projectId"),
                        "TRX_AMOUNT": line.get("totalPrice", line.get("amount")),
                        "ACCOUNTNAME": line.get("accountName"),
                        "ENTRYDESCRIPTION": line.get("description"),
                        "LOCATIONID": line.get("locationId") or payload.get("LOCATIONID"),  # same as header level by default
                        "CLASSID": line.get("classId"),
                        "ACCOUNTNO": line.get("accountNumber"),
                        "VENDORID": line.get("supplierNumber", line.get("supplierCode")),
                    }

                    if line.get("supplierId"):
                        self.get_vendors()
                        supplier_recordno = str(line.get("supplierId"))
                        vendor_id = IntacctSink.vendors_recordno.get(supplier_recordno)
                        if not vendor_id:
                            return {
                                "error": f"ERROR: Vendor with RECORDNO '{supplier_recordno}' does not exist."
                            }
                        item["VENDORID"] = vendor_id

                    if line.get("supplierName") and not item.get("VENDORID"):
                        self.get_vendors()
                        item["VENDORID"] = IntacctSink.vendors[line["supplierName"]]

                    class_name = line.get("className")
                    if class_name and not item.get("CLASSID"):
                        self.get_classes()
                        try:
                            item["CLASSID"] = IntacctSink.classes[class_name]
                        except:
                            self.logger.info(
                                f"Skipping class because Class {class_name} does not exist. Did you mean any of these: {list(IntacctSink.classes.keys())}?"
                            )

                    self.get_accounts()
                    account_name = line.get("accountName")
                    account_id = line.get("accountId")
                    account_number = line.get("accountNumber")
                    
                    if account_id:
                        try:
                            item["ACCOUNTNO"] = self.get_account_no_by_account_id(account_id)
                        except Exception:
                            self.logger.warning(f"ACCOUNTNO lookup by ID '{account_id}' failed, falling back to name lookup")

                    if not item.get("ACCOUNTNO") and account_number and account_number in IntacctSink.accounts.values():
                        item["ACCOUNTNO"] = account_number

                    if not item.get("ACCOUNTNO") and account_name and account_name in IntacctSink.accounts:
                        item["ACCOUNTNO"] = IntacctSink.accounts.get(account_name)

                    if not item.get("ACCOUNTNO"):
                        return {
                            "error": f"ERROR: ACCOUNTNAME or ACCOUNTNO not found for this tenant in item {item}. \n Intaccts Requires an ACCOUNTNO associated with each line item"
                        }

                    # departmentid is optional
                    department_id = line.get("departmentId")
                    department = line.get("department")
                    department_name = line.get("departmentName")
                    if department_id:
                        self.get_departments()
                        dept_recordno = str(department_id)
                        department_id_value = IntacctSink.departments_recordno.get(dept_recordno)
                        if not department_id_value:
                            self.logger.warning(f"Department with RECORDNO '{dept_recordno}' not found, trying name lookup")
                        else:
                            item["DEPARTMENTID"] = department_id_value

                    if not item.get("DEPARTMENTID") and (department or department_name):
                        self.get_departments()
                        item["DEPARTMENTID"] = IntacctSink.departments.get(
                            department
                        ) or IntacctSink.departments.get(department_name)

                    if department_id and not item.get("DEPARTMENTID"):
                        return {
                            "error": f"ERROR: Department with RECORDNO '{department_id}' does not exist."
                        }

                    location_name = line.get("location")
                    if location_name and not item["LOCATIONID"]:
                        self.get_locations()
                        item["LOCATIONID"] = IntacctSink.locations.get(location_name)
                        if not item["LOCATIONID"]:
                            return {
                                "error": f"Location '{location_name}' does not exist or is inactive. Did you mean any of these: {list(self.locations.keys())}?"
                            }
                    if not item["LOCATIONID"] and payload["LOCATIONID"]:
                        item["LOCATIONID"] = payload["LOCATIONID"]

                    project_name = line.get("projectName")
                    project_id = line.get("projectId")
                    if (project_name or project_id) and not item["PROJECTID"]:
                        self.get_projects()
                        if project_name:
                            item["PROJECTID"] = IntacctSink.projects.get(project_name)
                        if not item["PROJECTID"] and project_id and str(project_id) in IntacctSink.projects.values():
                            item["PROJECTID"] = str(project_id)
                        if not item["PROJECTID"]:
                            self.logger.warning(
                                f"PROJECT '{project_name or project_id}' not found by NAME or PROJECTID — leaving PROJECTID empty"
                            )

                    item_name = line.get("productName")
                    if item_name:
                        self.get_items()
                        item["ITEMID"] = IntacctSink.items.get(item_name)

                    # add custom fields to the item payload
                    custom_fields = parse_objs(line.get("customFields", "[]"))
                    if custom_fields:
                        [
                            item.update({cf.get("name"): cf.get("value")})
                            for cf in custom_fields
                        ]
                    
                    bill_items.append(item)

                    # get employee id
                    if line.get("employeeId"):
                        item["EMPLOYEEID"] = self.get_employee_id_by_recordno(line["employeeId"])

                payload["APBILLITEMS"] = { "APBILLITEM": bill_items }

            # send payload and attachments
            payload = clean_convert(payload)
            return {
                "payload": {"APBILL": payload},
                "attachments": record.get("attachments"),
                "entity_id": record.get("entityId"),
            }
        except Exception as e:
            return {"error": e.__repr__()}

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        with self.in_entity((record or {}).get("entity_id")):
            return self.upsert_bill(record, context)

    def upsert_bill(self, record: dict, context: dict) -> None:
        state_updates = {}

        if not record:
            raise Exception("Received an empty record, skipping.")

        if "error" in record:
            raise Exception(f"Record error: {record['error']}")

        try:
            payload = record["payload"]
            attachments = record.get("attachments")
            record_id = payload["APBILL"].get("RECORDID", None)
        except KeyError as e:
            raise KeyError(f"Missing expected key in record: {e}")
        
        # post/update attachments if exist
        supdoc_id = None
        if attachments:
            if not record_id:
                self.logger.error("No RECORDID found in the payload. Skipping sending attachments as no pk was found to create the folder and/or supdoc.")
            try:
                supdoc_id = self.post_attachments(attachments, record_id, payload["APBILL"].get("VENDORID"))
                if supdoc_id:
                    payload["APBILL"]["SUPDOCID"] = supdoc_id
            except Exception as e:
                self.logger.error(f"Failed to post attachments for RECORDID {record_id}: {e}")
                raise

        # post/update bill
        try:
            action = "update" if payload["APBILL"].get("RECORDNO") else "create"
            response = self.request_api("POST", request_data={action: payload})
            bill_id = response["data"]["apbill"]["RECORDNO"]

            state_updates = self.get_record_url("APBILL", bill_id, state_updates)

            # Step 3: Log success and return the bill ID, success status, and state updates
            self.logger.info(f"Successfully {action}d bill with RECORDNO {bill_id}")
            return bill_id, True, state_updates
        except Exception as e:
            self.logger.error(f"Failed to {action} bill with RECORDID {record_id}: {e}")

            # Step 4: If bill creation failed and attachments were sent, delete the attachments
            if supdoc_id and action == "create":
                try:
                    self.logger.info(f"Deleting attachments for failed bill creation with RECORDID {record_id}...")
                    self.request_api("POST", request_data={"delete_supdoc": {"@key": supdoc_id}})
                except Exception as delete_error:
                    self.logger.error(f"Failed to delete attachments with SUPDOCID {supdoc_id}: {delete_error}")
            
            raise Exception(f"Failed to {action} bill: {e}")


class BillPayment(IntacctSink):
    """IntacctV3 target sink class."""

    name = "BillPayment"


    def preprocess_record(self, record: dict, context: dict) -> dict:
        if not record.get("billId"):
            return {"error": "billId is a required field"}

        # Get the bill with the id
        bills = self.get_records("APBILL", [
            "RECORDNO",
            "VENDORNAME",
            "VENDORID",
            "RECORDID",
            "DOCNUMBER",
            "CURRENCY",
            "TRX_TOTALDUE",
        ], filter={"filter": {"equalto": {"field": "RECORDNO", "value": f"{record['billId']}"}}})

        if not bills:
            raise Exception(f"No bill with id={record['billId']} found.")

        # get the bill
        bill = bills[0]

        # If no payment date is set, we fall back to today
        payment_date = record.get("paymentDate")

        if payment_date is None:
            payment_date = datetime.today().strftime("%m/%d/%Y")

        if not record.get("bankAccountName"):
            return {"error": "bankAccountName is a required field"}

        bank_name = record["bankAccountName"]
        # TODO: not sure why we need this
        if "--" in bank_name:
            bank_name = bank_name.split("--")[0]

        if not record.get("paymentMethod"):
            return {"error": "paymentMethod is a required field"}

        payload = {
            "FINANCIALENTITY": bank_name,
            "PAYMENTMETHOD": record["paymentMethod"],
            "VENDORID": record.get("vendorId") or bill["VENDORID"],
            "CURRENCY": record.get("currency") or bill["CURRENCY"],
            "PAYMENTDATE": payment_date,
            "APPYMTDETAILS": {
                "APPYMTDETAIL": {
                    "RECORDKEY": bill["RECORDNO"],
                    "TRX_PAYMENTAMOUNT": record.get("amount") or bill["TRX_TOTALDUE"],
                }
            },
        }

        return {"APPYMT": payload}


    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        state_updates = dict()
        if record.get("error"):
            raise Exception(record["error"])

        if record:
            response = self.request_api("POST", request_data={"create": record})
            id = response["data"]["appymt"]["RECORDNO"]

            state_updates = self.get_record_url("APPYMT", id, state_updates)
            return id, True, state_updates

class PurchaseOrders(IntacctSink):
    """IntacctV3 target sink class."""

    name = "PurchaseOrders"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        try:
            # Map purchase order
            payload = {
                "transactiontype": "Purchase Order",
                "RECORDNO": record.get("id"),
                "datecreated": record.get("transactionDate"),
                "vendorid": record.get("vendorId"),
                "documentno": record.get("number"),
                "referenceno": record.get("referenceNumber"),
                "termname": record.get("paymentTerm"),
                "datedue": record.get("dueDate"),
                "message": record.get("description"),
                "returnto": {"contactname": None},
                "payto": {"contactname": None},
                "basecurr": record.get("currency"),
                "currency": record.get("currency"),
                "exchratetype": "Intacct Daily Rate"
            }

            existing_order = None
            if payload.get("RECORDNO"):
                recordno = payload.get("RECORDNO")

                # validate RECORDNO
                invalid_chars = r"[\"\'&<>#?]"  # characters not allowed for RECORDNO [&, <, >, #, ?]
                is_id_valid = not bool(re.search(invalid_chars, recordno))

                if not is_id_valid:
                    raise Exception(
                        f"RECORDNO '{payload.get('RECORDNO')}' contains one or more invalid characters '&,<,>,#,?'. Please provide a RECORDNO that does not include these characters."
                    )

                # check if bill exists
                existing_order = self.get_records(
                    "PODOCUMENT",
                    fields=["RECORDNO", "DOCNO"],
                    filter={
                        "filter": {
                            "equalto": {
                                "field": "RECORDNO",
                                "value": recordno,
                            }
                        }
                    },
                    docparid="Purchase Order"
                )
            
            existing_order_lines = None
            if existing_order:
                payload["@key"] = f"Purchase Order-{existing_order[0]['DOCNO']}"

                existing_order_lines = self.get_records(
                    "PODOCUMENTENTRY",
                    fields=["RECORDNO"],
                    filter={
                        "filter": {
                            "equalto": {
                                "field": "DOCHDRNO",
                                "value": recordno,
                            }
                        }
                    },
                    docparid="Purchase Order"
                )

            # look for vendorName and vendorId
            vendor_name = record.get("vendorName")
            if vendor_name and not payload.get("vendorid"):
                self.get_vendors()
                try:
                    payload["vendorid"] = IntacctSink.vendors[vendor_name]
                except:
                    return {
                        "error": f"ERROR: Vendor {vendor_name} does not exist. Did you mean any of these: {list(IntacctSink.vendors.keys())}?"
                    }

            if payload.get("datecreated"):
                payload["datecreated"] = convert_date(payload.get("datecreated"))

            if payload.get("datedue"):
                payload["datedue"] = convert_date(payload.get("datedue"))

            # process items
            po_items = []
            for item in record.get("lineItems", []):
                item_payload = {
                    "itemid": item.get("productId"),
                    "quantity": item.get("quantity"),
                    "unit": "Each",
                    "price": item.get("unitPrice"),
                    "tax": item.get("taxAmount"),
                    "locationid": item.get("locationId"),
                    "departmentid": item.get("departmentId"),
                    "memo": item.get("description"),
                    "projectid": item.get("projectId"),
                    "employeeid": item.get("employeeId"),
                    "classid": item.get("classId")
                }

                project_name = item.pop("projectName", None)
                if project_name and not item_payload.get("projectid"):
                    self.get_projects()
                    try:
                        item_payload["projectid"] = IntacctSink.projects[project_name]
                    except:
                        raise Exception(
                            f"ERROR: projectname {project_name} not found for this account."
                        )

                location_name = item.pop("locationName", None)
                if location_name and not item_payload.get("locationid"):
                    self.get_locations()
                    try:
                        item_payload["locationid"] = IntacctSink.locations[location_name]
                    except:
                        raise Exception(
                            f"ERROR: locationname {location_name} not found for this account."
                        )

                class_name = item.pop("className", None)
                if class_name and not item_payload.get("classid"):
                    self.get_classes()
                    try:
                        item_payload["classid"] = IntacctSink.classes[class_name]
                    except:
                        raise Exception(
                            f"ERROR: classname {class_name} not found for this account."
                        )

                department_name = item.pop("departmentName", None)
                if department_name and not item_payload.get("departmentid"):
                    self.get_departments()
                    try:
                        item_payload["departmentid"] = IntacctSink.departments[department_name]
                    except:
                        raise Exception(
                            f"ERROR: departmentname {department_name} not found for this account."
                        )

                po_items.append(item_payload)

            # if it's an update
            if payload.get("@key"):
                fields_remove = ["vendorid", "transactiontype", "documentno"]
                for field in fields_remove:
                    payload.pop(field, None)

                payload["updatepotransitems"] = {"potransitem": po_items}
                if existing_order_lines:
                    # delete existing lines
                    payload["updatepotransitems"]["updatepotransitem"] = [{"@line_num": n, "itemid": None} for n in range(1, len(existing_order_lines)+1)] 
            else:
                payload["potransitems"] = {"potransitem": po_items}

            return payload
        except Exception as e:
            return {"error": e.__repr__()}

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        state_updates = {}

        if not record:
            raise Exception("Received an empty record, skipping.")

        if "error" in record:
            raise Exception(f"Record error: {record['error']}")

        record_id = record.pop("RECORDNO", record.get("documentno"))

        # post/update record
        try:
            action = "update_potransaction" if record.get("@key") else "create_potransaction"
            response = self.request_api("POST", request_data={action: record})
            po_key = response["key"]

            order = self.get_records(
                "PODOCUMENT",
                fields=["RECORDNO"],
                filter={
                    "filter": {
                        "equalto": {
                            "field": "DOCNO",
                            "value": po_key.split("-")[1],
                        }
                    }
                },
                docparid="Purchase Order"
            )
            po_id = order[0]["RECORDNO"]
            if action == "update_potransaction":
                state_updates["is_updated"] = True

            state_updates = self.get_record_url("PODOCUMENT", po_id, state_updates)

            # Step 3: Log success and return the PO ID, success status, and state updates
            self.logger.info(f"Successfully {action}d Purchase Order with id {po_id}")
            return po_id, True, state_updates
        except Exception as e:
            self.logger.error(f"Failed to {action} Purchase Order with ID {record_id}: {e}")
            raise Exception(f"Failed to {action} Purchase Order: {e}")
