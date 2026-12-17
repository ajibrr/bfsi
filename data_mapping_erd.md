# BFSI Data Mapping — Entity Relationship Diagram (UML)

This ERD models the 7 raw CSV entities, their columns (PK/FK), and their
relationships as defined in `raw_csv_mapping.md`.

## Entity Relationship Diagram (Mermaid ERD)

```mermaid
erDiagram
    CUSTOMERS ||--o{ ACCOUNTS     : "owns (1:N)"
    CUSTOMERS ||--o{ POLICIES     : "owns (1:N)"
    CUSTOMERS ||--o{ CLAIMS       : "files (1:N)"
    CUSTOMERS ||--o{ EVENTS       : "generates (1:N)"
    ACCOUNTS  ||--o{ TRANSACTIONS : "has (1:N)"
    CUSTOMERS ||--o{ TRANSACTIONS : "denormalized ref (1:N)"
    POLICIES  ||--o{ CLAIMS       : "has (1:N)"
    PROVIDERS ||--o{ CLAIMS       : "processes (1:N)"

    CUSTOMERS {
        string   customer_id   PK "Unique customer id"
        string   first_name       "NOT NULL"
        string   last_name        "NOT NULL"
        string   email            "nullable"
        string   phone            "nullable"
        date     date_of_birth    "NOT NULL, age >= 18"
        string   address          "nullable"
        string   city             "nullable"
        string   state            "nullable"
        string   country          "nullable"
        string   kyc_status       "Verified|Pending|Rejected"
    }

    ACCOUNTS {
        string   account_id     PK "Unique account id"
        string   customer_id    FK "-> customers.customer_id"
        string   account_type      "Checking|Savings|Money Market"
        string   account_number    "masked/encrypted"
        decimal  balance           "DECIMAL(15,2), >= 0"
        string   currency          "NOT NULL"
        date     opened_date       "<= TODAY"
        string   status            "Active|Closed"
    }

    TRANSACTIONS {
        string    transaction_id   PK "Unique transaction id"
        string    account_id       FK "-> accounts.account_id"
        string    customer_id      FK "-> customers.customer_id (denorm)"
        string    transaction_type    "Debit|Credit"
        decimal   amount              "DECIMAL(15,2), > 0"
        timestamp transaction_date    "not in future"
        string    merchant_name       "nullable"
        string    merchant_category   "nullable"
        string    merchant_location   "nullable"
        string    description         "nullable"
    }

    POLICIES {
        string   policy_id      PK "Unique policy id"
        string   customer_id    FK "-> customers.customer_id"
        string   policy_type       "Life|Health|Auto|Home"
        string   policy_number     "NOT NULL"
        decimal  premium_amount    "DECIMAL(15,2), > 0"
        date     start_date        "not in future"
        date     end_date          "nullable, >= start_date"
        string   status            "Active|Inactive|Lapsed"
    }

    CLAIMS {
        string   claim_id       PK "Unique claim id"
        string   policy_id      FK "-> policies.policy_id"
        string   customer_id    FK "-> customers.customer_id"
        decimal  claim_amount      "DECIMAL(15,2), > 0"
        date     claim_date        "not in future"
        date     submission_date   ">= claim_date"
        string   claim_status      "Open|Closed|Pending|Approved|Rejected"
        string   claim_type        "Health|Auto|Home|Life"
        string   provider_id    FK "-> providers.provider_id (nullable)"
    }

    PROVIDERS {
        string   provider_id    PK "Unique provider id"
        string   provider_name     "NOT NULL"
        string   provider_type     "Hospital|Clinic|Lab|Pharmacy|Auto Repair"
        string   location          "nullable"
        string   city              "nullable"
        string   country           "nullable"
        string   risk_rating       "Low|Medium|High|Critical"
    }

    EVENTS {
        string    event_id       PK "Unique event id"
        string    event_type        "Create|Update|Delete|Read"
        string    entity_type       "Customer|Account|Transaction|Policy|Claim"
        string    entity_id      FK "-> id of affected entity"
        timestamp event_timestamp   "NOT NULL"
        string    user_id           "nullable"
        string    action            "nullable"
    }
```

## Class-style UML view (Mermaid classDiagram)

An alternative UML representation showing the same entities as classes with
their key attributes and directed FK associations.

```mermaid
classDiagram
    direction LR

    class Customers {
        +String customer_id  «PK»
        String first_name
        String last_name
        Date   date_of_birth
        String kyc_status
    }

    class Accounts {
        +String account_id  «PK»
        String customer_id  «FK»
        Decimal balance
        String status
    }

    class Transactions {
        +String transaction_id  «PK»
        String account_id  «FK»
        String customer_id «FK»
        Decimal amount
        Timestamp transaction_date
    }

    class Policies {
        +String policy_id  «PK»
        String customer_id «FK»
        Decimal premium_amount
        String status
    }

    class Claims {
        +String claim_id  «PK»
        String policy_id  «FK»
        String customer_id «FK»
        String provider_id «FK»
        Decimal claim_amount
    }

    class Providers {
        +String provider_id  «PK»
        String provider_name
        String risk_rating
    }

    class Events {
        +String event_id  «PK»
        String entity_type
        String entity_id  «FK»
        Timestamp event_timestamp
    }

    Accounts     --> Customers  : customer_id
    Transactions --> Accounts   : account_id
    Transactions --> Customers  : customer_id
    Policies     --> Customers  : customer_id
    Claims       --> Policies   : policy_id
    Claims       --> Customers  : customer_id
    Claims       --> Providers  : provider_id
    Events       ..> Customers  : entity_id (polymorphic)
```

## Legend

| Symbol | Meaning |
|--------|---------|
| `PK` / `«PK»` | Primary Key (unique, not null) |
| `FK` / `«FK»` | Foreign Key (references parent table) |
| `\|\|--o{` | One-to-many (1:N) relationship |
| `-->` | Directed FK association (child → parent) |
| `..>` | Polymorphic / soft reference (Events.entity_id) |

> **Central hub:** `customer_id` is the master key — every entity traces back
> to `CUSTOMERS`, directly or through `ACCOUNTS`, `POLICIES`, or `CLAIMS`.
