package org.apache.accumulo.core.spi.fs;

import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.spi.common.ServiceEnvironment;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.Set;

import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.createStrictMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.replay;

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
    public void testPartitions(){
        expect(systemConf.getCustom("volume.chooser.random.suffix.radix")).andReturn("2").atLeastOnce();
        expect(systemConf.getCustom("volume.chooser.random.suffix.numerals")).andReturn("10").atLeastOnce();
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
