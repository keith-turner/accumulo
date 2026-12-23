/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.core.spi.fs;

import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.createStrictMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.replay;

import java.util.Optional;
import java.util.Set;

import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.spi.common.ServiceEnvironment;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class PartitioningVolumeChooserTest {

  private ServiceEnvironment serviceEnv;
  private ServiceEnvironment.Configuration tableConf;
  private ServiceEnvironment.Configuration systemConf;
  private PartitioningVolumeChooser chooser;

  @BeforeEach
  public void before() {
    serviceEnv = createStrictMock(ServiceEnvironment.class);

    chooser = new PartitioningVolumeChooser();

    tableConf = createStrictMock(ServiceEnvironment.Configuration.class);
    systemConf = createStrictMock(ServiceEnvironment.Configuration.class);
    expect(serviceEnv.getConfiguration(anyObject())).andReturn(tableConf).anyTimes();
    expect(serviceEnv.getConfiguration()).andReturn(systemConf).anyTimes();
  }

  @Test
  public void testPartitions() {
    expect(systemConf.getCustom("volume.chooser.random.suffix.radix")).andReturn("2").atLeastOnce();
    expect(systemConf.getCustom("volume.chooser.random.suffix.numerals")).andReturn("10")
        .atLeastOnce();
    replay(serviceEnv, tableConf, systemConf);

    VolumeChooserEnvironment env = new VolumeChooserEnvironment() {

      @Override
      public Text getEndRow() {
        return null;
      }

      @Override
      public Optional<TableId> getTable() {
        return Optional.empty();
      }

      @Override
      public Scope getChooserScope() {
        return Scope.TABLE;
      }

      @Override
      public ServiceEnvironment getServiceEnv() {
        return serviceEnv;
      }
    };

    System.out.println(chooser.choose(env, Set.of("s3a://bucket1/accumulo")));
  }

}
