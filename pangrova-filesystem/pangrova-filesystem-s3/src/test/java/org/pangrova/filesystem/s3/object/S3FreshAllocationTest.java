package org.pangrova.filesystem.s3.object;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

final class S3FreshAllocationTest {
    private static final String WRITER = "arn:aws:iam::123456789012:role/native-writer";
    private static final String OBSERVER = "arn:aws:iam::123456789012:role/independent-reader";
    private static final String CONTRACT =
            """
{"Version":"2012-10-17","Statement":[
 {"Effect":"Deny","Principal":"*","NotAction":["s3:Get*","s3:List*"],"Resource":"arn:aws:s3:::native-fixture"},
 {"Effect":"Deny","Principal":"*","NotAction":["s3:Get*","s3:List*"],"Resource":"arn:aws:s3:::native-fixture/original/*",
  "Condition":{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:role/native-writer"}}},
 {"Effect":"Deny","Principal":"*","Action":["s3:ListBucketVersions","s3:ListBucketMultipartUploads"],
  "Resource":"arn:aws:s3:::native-fixture",
  "Condition":{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:role/independent-reader"}}}
]}\
""";

    private static void verify(String actual, String expected) {
        S3FreshAllocation.requirePolicy(
                actual,
                "native-fixture",
                "original",
                WRITER,
                OBSERVER,
                Sha256Digests.sha256Hex(expected));
    }

    @Test
    void originalPolicyNeedsBothDistinctProviderRolesAndAnUnconditionalControlPlaneDeny() {
        assertDoesNotThrow(() -> verify(CONTRACT, CONTRACT));
        for (String changed :
                new String[] {
                    CONTRACT.replace("native-writer", "other-writer"),
                    CONTRACT.replace(OBSERVER, WRITER),
                    CONTRACT.replace("ArnNotEquals", "ArnEquals"),
                    CONTRACT.replace("original/*", "other/*"),
                    CONTRACT.replace("\"Deny\"", "\"Allow\",\"Effect\":\"Deny\""),
                    CONTRACT + "{}",
                    CONTRACT.replace("\"s3:ListBucketMultipartUploads\"", "\"s3:ListBucket\""),
                    CONTRACT.replace("\"s3:List*\"", "\"s3:*\"")
                }) {
            assertThrows(SecurityException.class, () -> verify(changed, changed));
        }
        assertThrows(SecurityException.class, () -> verify(CONTRACT, CONTRACT + " "));
    }
}
