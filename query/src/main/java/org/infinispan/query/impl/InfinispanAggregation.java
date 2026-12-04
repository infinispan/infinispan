package org.infinispan.query.impl;

import java.util.Map;

import org.hibernate.search.engine.search.aggregation.SearchAggregation;
import org.infinispan.query.objectfilter.impl.syntax.parser.AggregationPropertyPath;
import org.infinispan.query.objectfilter.impl.ql.AggregationFunction;

public class InfinispanAggregation<T, V> {

   private final SearchAggregation<Map<T, V>> searchAggregation;
   private final AggregationPropertyPath propertyPath;
   private final boolean displayGroupFirst;

   public InfinispanAggregation(SearchAggregation<Map<T, V>> searchAggregation, AggregationPropertyPath propertyPath,
                                boolean displayGroupFirst) {
      this.searchAggregation = searchAggregation;
      this.propertyPath = propertyPath;
      this.displayGroupFirst = displayGroupFirst;
   }

   public SearchAggregation<Map<T, V>> searchAggregation() {
      return searchAggregation;
   }

   public AggregationPropertyPath propertyPath() {
      return propertyPath;
   }

   public boolean displayGroupFirst() {
      return displayGroupFirst;
   }

   public Object merge(Object left, Object right) {
      if (propertyPath.getAggregationFunction() == AggregationFunction.AVG) {
         return mergeAverage((Object[]) left, (Object[]) right);
      }
      return (Long) left + (Long) right;
   }

   public Object value(Object value) {
      if (propertyPath.getAggregationFunction() == AggregationFunction.AVG) {
         Object[] average = (Object[]) value;
         long count = ((Number) average[1]).longValue();
         return count == 0 ? null : ((Number) average[0]).doubleValue() / count;
      }
      return value;
   }

   private static Object[] mergeAverage(Object[] left, Object[] right) {
      return new Object[] {
            ((Number) left[0]).doubleValue() + ((Number) right[0]).doubleValue(),
            ((Number) left[1]).longValue() + ((Number) right[1]).longValue()
      };
   }
}
