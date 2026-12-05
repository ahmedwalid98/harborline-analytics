# Harborline Operations Runbook

## Secret rotation — DATA-14

### Objective

Rotate a credential without exposing secret values or disrupting dependent workloads.


### Procedure

1. Identify workloads using the credential.
2. Verify connectivity before rotation.
3. Generate a replacement credential.
4. Update the appropriate secret store.
5. Verify connectivity with the replacement credential.
6. Revoke the previous credential.
7. Verify that the previous credential is no longer valid.

### Results

| Verification | Result |
|---|---|
| Connectivity before rotation | Approved |
| Replacement credential configured | Approved |
| Connectivity after rotation | Approved |
| Old credential revoked | Approved |
| Old credential rejected | Approved |

### Recovery procedure

If the replacement credential fails, investigate its permissions and configuration. Restore connectivity using an authorized valid credential.

### Lessons learned

Record any issues encountered and improvements identified during the rotation drill.

No actual credential values are recorded in this runbook.
