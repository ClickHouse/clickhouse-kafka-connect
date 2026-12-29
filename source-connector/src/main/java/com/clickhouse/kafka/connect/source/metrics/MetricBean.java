package com.clickhouse.kafka.connect.source.metrics;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import javax.management.Attribute;
import javax.management.AttributeList;
import javax.management.AttributeNotFoundException;
import javax.management.DynamicMBean;
import javax.management.MBeanAttributeInfo;
import javax.management.MBeanInfo;

/** A read-only MBean whose attributes are read from suppliers each time JMX asks. */
final class MetricBean implements DynamicMBean {

    private final String description;
    private final Map<String, Supplier<?>> values = new LinkedHashMap<>();
    private final Map<String, MBeanAttributeInfo> infos = new LinkedHashMap<>();

    MetricBean(String description) {
        this.description = description;
    }

    MetricBean add(String name, Class<?> type, String doc, Supplier<?> value) {
        values.put(name, value);
        infos.put(name, new MBeanAttributeInfo(name, type.getName(), doc, true, false, false));
        return this;
    }

    @Override
    public Object getAttribute(String name) throws AttributeNotFoundException {
        Supplier<?> value = values.get(name);
        if (value == null) {
            throw new AttributeNotFoundException(name);
        }
        return value.get();
    }

    @Override
    public AttributeList getAttributes(String[] names) {
        AttributeList list = new AttributeList();
        for (String name : names) {
            Supplier<?> value = values.get(name);
            if (value != null) {
                list.add(new Attribute(name, value.get()));
            }
        }
        return list;
    }

    @Override
    public void setAttribute(Attribute attribute) throws AttributeNotFoundException {
        throw new AttributeNotFoundException(attribute.getName() + " is read-only");
    }

    @Override
    public AttributeList setAttributes(AttributeList attributes) {
        return new AttributeList();
    }

    @Override
    public Object invoke(String action, Object[] params, String[] signature) {
        throw new UnsupportedOperationException("no operations: " + action);
    }

    @Override
    public MBeanInfo getMBeanInfo() {
        return new MBeanInfo(
                MetricBean.class.getName(),
                description,
                infos.values().toArray(new MBeanAttributeInfo[0]),
                null,
                null,
                null);
    }
}
