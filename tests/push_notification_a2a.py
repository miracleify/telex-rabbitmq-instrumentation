queue_input = [
    [
        {
            "channel_id": "30181a60-1913-490a-a7db-2471e4595e14",
            "message_content": {
                "jsonrpc": "2.0",
                "result": {
                    "id": "1f909f79-c07a-4c9b-889c-0d6a2619829c",
                    "contextId": "d4e277e8-da7a-415f-918f-54c73995ed9a",
                    "status": {
                        "state": "completed",
                        "timestamp": "2025-11-03T17:02:15.711297Z",
                        "message": {
                            "messageId": "44c92602-ea59-4af8-923e-88d06176c03b",
                            "role": "agent",
                            "parts": [
                                {
                                    "kind": "text",
                                    "text": "# ✅ Code Review Complete - PR #11\n\n**Feature/atomic property image upload** by @SamuelOshin\n\n## 🟢 Risk: **LOW** | ✅ Approve\n\n📊 **16 files** changed (+194/-59) • **20 issues** found\n\n### Issues Found:\n🔒 **6 Security** issues\n⚡ **7 Performance** issues\n📐 **7 Best Practice** violations\n\n### 💡 Top Concerns:\n1. 📐 BEST PRACTICES: Focus on code organization (3 issue(s))\n\n*Full details in artifacts • Analysis: 39.1s*",
                                }
                            ],
                            "kind": "message",
                            "taskId": "1f909f79-c07a-4c9b-889c-0d6a2619829c",
                            "timestamp": "2025-11-03T17:02:15.711184Z",
                        },
                        "progress": 1,
                    },
                    "artifacts": [
                        {
                            "artifactId": "7ed7fd24-d9ba-4a27-abe4-1fd3d5b371d4",
                            "name": "PR #11 Analysis",
                            "parts": [
                                {
                                    "kind": "text",
                                    "text": "# Pull Request Analysis Report\n\n**PR #11**: Feature/atomic property image upload\n**Author**: SamuelOshin\n**Repository**: SamuelOshin/XlideLand-RealEstate\n**URL**: https://github.com/SamuelOshin/XlideLand-RealEstate/pull/11\n\n## Executive Summary\n\nThis pull request implements atomic image uploads for property listings, enhancing the user experience by allowing images to be uploaded in a more efficient and reliable manner. The code demonstrates a good understanding of the core functionality, but the review revealed several areas for improvement, primarily related to best practices and performance optimizations.\n\nThe overall risk level is medium. While no critical security or high-impact performance issues were identified, the number of best practice violations and performance concerns warrants attention before merging. Addressing these issues will improve the maintainability and scalability of the new feature.\n\nKey Concerns:\n1.  **Image Resizing:** The current implementation lacks image resizing functionality, which could lead to performance issues and increased storage costs as larger images are uploaded. Consider implementing image resizing using a library like Pillow to optimize image sizes.\n2.  **Database Queries:** Several database queries within the image upload process could be optimized to improve performance. Review the query patterns and consider batching operations or using more efficient query methods.\n3.  **Error Handling:** While basic error handling is present, it could be improved to provide more informative error messages to the user and better logging for debugging purposes.\n4.  **File Naming:** The current file naming convention for uploaded images should be reviewed to ensure uniqueness and prevent potential conflicts. Consider using a UUID or a similar approach.\n\nPositive Aspects:\n1.  The code is generally well-structured and follows a clear logical flow.\n2.  The atomic upload approach is a good design choice for this feature, improving reliability.\n\nRecommendation: Request changes. While there are no critical security or performance issues, the identified concerns regarding image resizing, database queries, error handling, and file naming must be addressed to ensure the long-term maintainability and performance of the feature.\n\n## Risk Assessment\n\n**Risk Level**: LOW\n**Recommendation**: APPROVE\n\n## Key Concerns\n\n- 📐 BEST PRACTICES: Focus on code organization (3 issue(s))\n\n## Statistics\n\n- Files changed: 16\n- Lines added: +194\n- Lines deleted: -59\n\n## 🔒 Security Findings (6)\n\n### 1. Missing Input Validation in Contact Model\n**Severity**: LOW\n**File**: `backend/contacts/models.py` (Line 62)\n\n**Description**: The `Contact` model in `backend/contacts/models.py` lacks input validation for fields like `name`, `email`, `subject`, and `message`. This can lead to data integrity issues and potential vulnerabilities if the application doesn't properly handle invalid data.\n\n**Recommendation**: Add `validators` and `max_length` to the fields in the `Contact` model.\n\n**CWE ID**: CWE-20\n\n### 2. Potential XSS vulnerability in frontend/src/app/properties/[id]/page_clean.tsx\n**Severity**: LOW\n**File**: `frontend/src/app/properties/[id]/page_clean.tsx`\n\n**Description**: The code likely displays data fetched from a backend, and if this data is not properly escaped, it could be vulnerable to Cross-Site Scripting (XSS) attacks.\n\n**Recommendation**: Ensure that any data fetched from the backend and displayed in the HTML is properly escaped using a library like `DOMPurify` or using the built-in escaping mechanisms of the frontend framework.\n\n**CWE ID**: CWE-79\n\n### 3-6. Similar XSS vulnerabilities in other frontend pages\n**Files**: page_new.tsx, about/page.tsx, contact/page.tsx, dashboard/inquiries/page.tsx\n\n## ⚡ Performance Findings (7)\n\n### 1. Missing index on contact_date field\n**Severity**: MEDIUM\n**File**: `backend/contacts/models.py`\n\n**Description**: The `contact_date` field is likely used for filtering and sorting. Without an index, database queries will be slower, especially as the table grows.\n\n**Recommendation**: Add an index to the `contact_date` field.\n\n### 2. Potential for N+1 query in contact retrieval\n**Severity**: LOW\n**File**: `backend/contacts/models.py`\n\n**Description**: If related models are accessed within a loop when retrieving contacts, it could lead to N+1 query problem.\n\n**Recommendation**: Use `select_related` or `prefetch_related` to optimize related object retrieval.\n\n### 3-7. Additional performance concerns in frontend pages\n\n## 📚 Best Practice Findings (7)\n\n### 1. Missing Docstrings and Comments\n**Category**: documentation\n**Severity**: HIGH\n\n**Recommendation**: Add docstrings to all classes and methods.\n\n### 2. Inconsistent Naming Convention\n**Category**: naming\n**Severity**: MEDIUM\n\n**Recommendation**: Ensure consistent use of naming conventions (snake_case, PascalCase).\n\n### 3-7. Additional best practice violations including missing unit tests and potential code duplication\n\n---\n*Analysis completed at 2025-11-02 22:43:07 UTC*\n*Powered by google (gemini-2.0-flash-lite)*",
                                }
                            ],
                        }
                    ],
                    "history": [
                        {
                            "messageId": "44c92602-ea59-4af8-923e-88d06176c03b",
                            "role": "agent",
                            "parts": [
                                {
                                    "kind": "text",
                                    "text": "# ✅ Code Review Complete - PR #11\n\n**Feature/atomic property image upload** by @SamuelOshin\n\n## 🟢 Risk: **LOW** | ✅ Approve\n\n📊 **16 files** changed (+194/-59) • **20 issues** found\n\n### Issues Found:\n🔒 **6 Security** issues\n⚡ **7 Performance** issues\n📐 **7 Best Practice** violations\n\n### 💡 Top Concerns:\n1. 📐 BEST PRACTICES: Focus on code organization (3 issue(s))\n\n*Full details in artifacts • Analysis: 39.1s*",
                                }
                            ],
                            "kind": "message",
                            "taskId": "1f909f79-c07a-4c9b-889c-0d6a2619829c",
                            "timestamp": "2025-11-03T17:02:15.711184Z",
                        }
                    ],
                    "kind": "task",
                },
                "id": "f934563f4e2f4c48a8a4e019fe385170",
            },
            "return_url": "https://api.telex.im/v1/webhooks/backend-queue/return",
            "route_type": "a2a_direct_message",
        }
    ],
    {},
    {"chain": None},
]


import asyncio
from telex_queue_processor.main import handle_a2a_push_notification


async def main():
    out = await handle_a2a_push_notification(queue_input[0][0])
    print(out)


asyncio.run(main())

