package org.infinispan.rest;

import org.infinispan.protostream.SerializationContextInitializer;
import org.infinispan.protostream.annotations.ProtoSchema;
import org.infinispan.protostream.annotations.ProtoSyntax;
import org.infinispan.rest.distribution.CacheDistributionInfo;
import org.infinispan.rest.distribution.KeyDistributionInfo;
import org.infinispan.rest.distribution.NodeDistributionInfo;
import org.infinispan.rest.hotkeys.HotKeyCountTask;
import org.infinispan.rest.hotkeys.NodeContainerHotKeys;
import org.infinispan.rest.hotkeys.NodeHotKeys;

@ProtoSchema(
      allowNullFields = true,
      dependsOn = org.infinispan.marshall.protostream.impl.GlobalContextInitializer.class,
      includeClasses = {
            CacheDistributionInfo.class,
            NodeDistributionInfo.class,
            KeyDistributionInfo.class,
            NodeHotKeys.class,
            HotKeyCountTask.class,
            NodeContainerHotKeys.class,
      },
      schemaFileName = "global.server.rest.proto",
      schemaFilePath = "org/infinispan/server/rest",
      schemaPackageName = "org.infinispan.global.server.rest",
      service = false,
      syntax = ProtoSyntax.PROTO3,
      orderedMarshallers = true
)
public interface GlobalContextInitializer extends SerializationContextInitializer { }
